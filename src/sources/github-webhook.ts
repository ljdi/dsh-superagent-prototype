/** Local GitHub webhook receiver: starts `gh webhook forward` beside the Source and turns webhook payloads into GitHub Triggers. */
import { spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import { createInterface } from 'node:readline'
import { setTimeout as delay } from 'node:timers/promises'
import { z } from 'zod'
import { issueTrigger, commentTrigger, pullTrigger, IssueSchema, CommentSchema, SOURCE, mentions } from './github-trigger.ts'
import { health, type SourceContext } from './host.ts'
import type { GithubConfig } from './github.ts'
import type { Trigger } from '../core/index.ts'
import { sameName } from '../infra/text.ts'

/** Events forwarded by `gh webhook forward` and mapped into GitHub Triggers. */
export const WEBHOOK_EVENTS = ['issues', 'issue_comment', 'pull_request', 'pull_request_review', 'pull_request_review_comment'] as const
const MAX_BODY_BYTES = 4 * 1024 * 1024
export const WEBHOOK_HEALTH = 'githubWebhook'

const Repository = z.looseObject({ full_name: z.string() })
const Base = z.looseObject({ repository: Repository, action: z.string().optional() })
const OpenedIssue = Base.extend({ issue: IssueSchema })
const OpenedPull = Base.extend({ pull_request: IssueSchema.omit({ state: true }).extend({ state: z.string().optional() }) })
const IssueComment = Base.extend({
  comment: CommentSchema,
  issue: z.looseObject({ number: z.number(), title: z.string().optional(), html_url: z.string(), user: z.looseObject({ login: z.string() }).nullish(),
    pull_request: z.looseObject({}).nullish() }),
})
const ReviewComment = Base.extend({ comment: CommentSchema, pull_request: z.looseObject({
  number: z.number(), title: z.string().optional(), html_url: z.string(), user: IssueSchema.shape.user,
}) })
const Review = Base.extend({ review: CommentSchema, pull_request: z.looseObject({
  number: z.number(), title: z.string().optional(), html_url: z.string(), user: IssueSchema.shape.user,
}) })

export interface WebhookMessage { trigger: Trigger; title?: string }
/**
 * Validates one webhook payload and maps it to the same Triggers and stable IDs the poller produces.
 * `subscribed` reports whether the Thread is already followed; it lets commented Threads receive follow-ups when observation switches are off.
 */
export function webhookMessages(event: string, payload: unknown, config: GithubConfig, login: string, subscribed: (number: number) => boolean): WebhookMessage[] {
  const base = Base.safeParse(payload)
  if (!base.success || !config.repository || !sameName(base.data.repository.full_name, config.repository)) return []
  const fromOther = (user: { login: string }) => !sameName(user.login, login)
  const allowed = (number: number, observed: boolean, text: string | null | undefined) => observed || mentions(text ?? '', login) || subscribed(number)
  if (event === 'issues') {
    const parsed = OpenedIssue.safeParse(payload)
    if (!parsed.success || parsed.data.action !== 'opened') return []
    const issue = parsed.data.issue
    if (!fromOther(issue.user)) return []
    if (!allowed(issue.number, config.observeIssues, issue.body)) return []
    return [{ trigger: issueTrigger(issue, login), title: issue.title }]
  }
  if (event === 'pull_request') {
    const parsed = OpenedPull.safeParse(payload)
    if (!parsed.success || parsed.data.action !== 'opened') return []
    const pull = parsed.data.pull_request
    if (!fromOther(pull.user)) return []
    if (!allowed(pull.number, config.observePulls, pull.body)) return []
    return [{ trigger: pullTrigger(pull, login), title: pull.title }]
  }
  if (event === 'issue_comment') {
    const parsed = IssueComment.safeParse(payload)
    if (!parsed.success || !['created', 'edited'].includes(parsed.data.action ?? '')) return []
    const { comment, issue } = parsed.data
    if (!fromOther(comment.user)) return []
    const isPr = !!issue.pull_request
    if (!allowed(issue.number, config.observeComments, comment.body)) return []
    const trigger = commentTrigger(comment, { number: issue.number, isPr, url: issue.html_url, ...(isPr && issue.user ? { prAuthor: issue.user.login } : {}) }, 'conversation', login)
    return trigger.text ? [{ trigger, ...(issue.title ? { title: issue.title } : {}) }] : []
  }
  if (event === 'pull_request_review_comment') {
    const parsed = ReviewComment.safeParse(payload)
    if (!parsed.success || !['created', 'edited'].includes(parsed.data.action ?? '')) return []
    const { comment, pull_request: pull } = parsed.data
    if (!fromOther(comment.user)) return []
    if (!allowed(pull.number, config.observeComments, comment.body)) return []
    const trigger = commentTrigger(comment, { number: pull.number, isPr: true, url: pull.html_url, prAuthor: pull.user.login }, 'inline', login)
    return trigger.text ? [{ trigger, ...(pull.title ? { title: pull.title } : {}) }] : []
  }
  if (event === 'pull_request_review') {
    const parsed = Review.safeParse(payload)
    if (!parsed.success || !['submitted', 'edited'].includes(parsed.data.action ?? '')) return []
    const { review, pull_request: pull } = parsed.data
    if (!fromOther(review.user)) return []
    if (!allowed(pull.number, config.observeComments, review.body)) return []
    const trigger = commentTrigger(review, { number: pull.number, isPr: true, url: pull.html_url, prAuthor: pull.user.login }, 'review', login)
    return trigger.text ? [{ trigger, ...(pull.title ? { title: pull.title } : {}) }] : []
  }
  return []
}

/** Starts `gh webhook forward` while the Source's webhook switch is on; an event reuses the poller's trigger IDs for deduplication. */
export function watchWebhook(ctx: SourceContext, signal: AbortSignal): Promise<void> {
  return run(ctx, signal).catch(error => { if (!signal.aborted) ctx.report(WEBHOOK_HEALTH, { state: 'error', detail: String(error) }) })
}
async function run(ctx: SourceContext, signal: AbortSignal): Promise<void> {
  await ctx.ready
  if (!ctx.configured()) { ctx.report(WEBHOOK_HEALTH, health('paused', 'setupPending')); return }
  let retry: number | undefined
  while (!signal.aborted) {
    const config = ctx.config<GithubConfig>(SOURCE)
    if (!config?.webhook) {
      ctx.report(WEBHOOK_HEALTH, health('paused', 'sourceOff'))
      await delay(5000, undefined, { signal }).catch(() => {})
      continue
    }
    const running = new AbortController()
    const stop = () => running.abort()
    const check = setInterval(() => { if (!ctx.config<GithubConfig>(SOURCE)?.webhook) running.abort() }, 5000)
    signal.addEventListener('abort', stop, { once: true })
    const began = Date.now()
    try { await forward(ctx, running.signal) }
    catch (error) { if (!running.signal.aborted) ctx.report(WEBHOOK_HEALTH, { state: 'error', detail: String(error) }) }
    finally { clearInterval(check); signal.removeEventListener('abort', stop) }
    if (signal.aborted) break
    retry = running.signal.aborted ? undefined : retryDelay(retry, Date.now() - began)
    if (retry !== undefined) await delay(retry, undefined, { signal }).catch(() => {})
  }
}
/** Wait before restarting a forwarder: 1s after a run that stayed up for a minute, otherwise exponential backoff up to 60s. */
function retryDelay(previous: number | undefined, ranMs: number): number {
  return previous === undefined || ranMs >= 60_000 ? 1000 : Math.min(previous * 2, 60_000)
}

async function forward(ctx: SourceContext, signal: AbortSignal): Promise<void> {
  const token = randomBytes(24).toString('hex')
  const route = `/webhooks/${token}`
  let chain = Promise.resolve()
  const server = createServer((req, res) => { void accept(ctx, req, res, route, () => chain, next => { chain = next }) })
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => { server.off('error', reject); resolve() })
  })
  const address = server.address() as AddressInfo | null
  if (!address) { server.close(); throw new Error('GitHub webhook receiver has no local address') }
  const url = `http://127.0.0.1:${address.port}${route}`
  ctx.report(WEBHOOK_HEALTH, { state: 'starting', detail: 'Starting GitHub webhook forwarder', at: new Date().toISOString() })
  const child = spawn(ctx.deployment.github.cli, [
    'webhook', 'forward', ...WEBHOOK_EVENTS.map(event => `--events=${event}`),
    `--repo=${ctx.deployment.repository}`, `--url=${url}`,
  ], { stdio: ['ignore', 'pipe', 'pipe'], env: { ...process.env, GH_PROMPT_DISABLED: '1' } })
  const stdout = createInterface({ input: child.stdout })
  const stderr = createInterface({ input: child.stderr })
  stdout.on('line', () => {})
  let diagnostic = ''
  let ready = false
  const stop = (): void => { child.kill('SIGTERM') }
  signal.addEventListener('abort', stop, { once: true })
  const timeout = setTimeout(() => { diagnostic = 'GitHub webhook forwarder did not start within 45 seconds'; stop() }, 45_000)
  stderr.on('line', (line: string) => {
    diagnostic = line.slice(0, 4000)
    if (line.includes('Forwarding Webhook events')) {
      ready = true
      clearTimeout(timeout)
      ctx.report(WEBHOOK_HEALTH, { state: 'ready', detail: `Listening for GitHub webhook events on 127.0.0.1:${address.port}`, at: new Date().toISOString() })
    }
  })
  const closeServer = (): Promise<void> => new Promise<void>(resolve => {
    server.close(() => resolve())
    server.closeAllConnections?.()
  })
  try {
    await new Promise<void>((resolve, reject) => {
      child.once('error', reject)
      child.once('close', (code: number | null) => {
        if (signal.aborted) resolve()
        else reject(new Error(`GitHub webhook forwarder exited (${code}, ready=${ready}): ${diagnostic}`))
      })
    })
  } finally {
    clearTimeout(timeout)
    signal.removeEventListener('abort', stop)
    stdout.close()
    stderr.close()
    await chain
    await closeServer()
  }
}

async function accept(ctx: SourceContext, req: IncomingMessage, res: ServerResponse, route: string, chain: () => Promise<void>, setChain: (next: Promise<void>) => void): Promise<void> {
  if (req.method !== 'POST' || req.url !== route) { res.writeHead(404); res.end('Not found'); return }
  let body: string
  try { body = await readBody(req) }
  catch (error) { res.writeHead(413); res.end(error instanceof Error ? error.message : 'Payload rejected'); return }
  const event = req.headers['x-github-event']
  if (typeof event !== 'string' || !event) { res.writeHead(400); res.end('Missing X-GitHub-Event'); return }
  const payload = (() => { try { return JSON.parse(body) as unknown } catch { return undefined } })()
  if (payload === undefined) { res.writeHead(400); res.end('Invalid JSON'); return }
  const next = chain().then(async () => {
    const config = ctx.config<GithubConfig>(SOURCE)
    if (!config?.webhook) return
    const subscribed = new Set(ctx.threads.subscribed(SOURCE).map(thread => Number(thread.ref.id)))
    const messages = webhookMessages(event, payload, config, ctx.deployment.github.login, number => subscribed.has(number))
    for (const message of messages) {
      await ctx.receive(message.trigger)
      const number = Number(message.trigger.meta.number)
      if (!number) continue
      const key = `github:${number}`
      if (message.title) ctx.threads.patch(key, { title: message.title })
      ctx.threads.describe(key, { label: message.title ? `#${number} ${message.title}` : `#${number}`, facts: { number: { value: `#${number}` } } })
    }
  }).catch(error => { ctx.report(WEBHOOK_HEALTH, { state: 'error', detail: String(error) }) })
  setChain(next.then(() => undefined, () => undefined))
  res.writeHead(202); res.end('Accepted')
}

async function readBody(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = []
  let size = 0
  for await (const chunk of req) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as string)
    size += bytes.byteLength
    if (size > MAX_BODY_BYTES) throw new Error('Webhook payload exceeds 4 MiB')
    chunks.push(bytes)
  }
  return Buffer.concat(chunks).toString('utf8')
}

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Engine, MemoryRepositories, type Assessor, type Executor } from '../src/core/index.ts'
import { Store } from '../src/app/store.ts'
import { SettingsSchema, settingsPolicy } from '../src/policy.ts'
import { SourceRegistry } from '../src/sources/registry.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { Commands } from '../src/infra/commands.ts'
import { sourceContextOf, type SourceContextDeps } from '../src/app/source-context.ts'
import { testDeployment } from './fixtures/deployment.ts'
import { githubKind } from '../src/sources/github.ts'
import { watchWebhook, webhookMessages } from '../src/sources/github-webhook.ts'
import { commentTrigger, issueTrigger, SOURCE } from '../src/sources/github-trigger.ts'
import type { Trigger } from '../src/core/index.ts'

const repo = { full_name: 'acme/widgets' }
const issue = { id: 1, number: 7, title: 'Fix it', state: 'open', created_at: '2026-01-01T00:00:00Z',
  html_url: 'https://github.com/acme/widgets/issues/7', user: { login: 'alice', type: 'User' }, body: 'Hi @agent-bot' }
const comment = { id: 99, body: 'Hi @agent-bot', user: { login: 'alice', type: 'User' },
  html_url: 'https://github.com/acme/widgets/issues/7#issuecomment-99', created_at: '2026-01-01T00:00:00Z' }
const config = (observe: Record<string, boolean> = {}) => githubKind.schema.parse({ repository: 'acme/widgets', cli: 'gh', ...observe })

describe('GitHub webhook payloads', () => {
  it('maps an opened Issue and comment to the poller\'s Trigger IDs and skips unaddressed or own events', () => {
    const opened = { action: 'opened', repository: repo, issue }
    expect(webhookMessages('issues', opened, config(), 'agent-bot', () => false)).toEqual([{ trigger: issueTrigger(issue, 'agent-bot'), title: 'Fix it' }])
    expect(webhookMessages('issues', opened, config(), 'agent-bot', () => false)[0]!.trigger.id)
      .toBe(issueTrigger(issue, 'agent-bot').id)
    expect(webhookMessages('issues', { ...opened, issue: { ...issue, body: 'no mention' } }, config(), 'agent-bot', () => false)).toEqual([])
    expect(webhookMessages('issues', { ...opened, issue: { ...issue, user: { login: 'agent-bot' } } }, config(), 'agent-bot', () => false)).toEqual([])
    const payload = { action: 'created', repository: repo, comment, issue: { number: 7, title: 'Fix it', html_url: issue.html_url } }
    expect(webhookMessages('issue_comment', payload, config(), 'agent-bot', () => false)).toEqual([
      { trigger: commentTrigger(comment, { number: 7, isPr: false, url: issue.html_url }, 'conversation', 'agent-bot'), title: 'Fix it' },
    ])
    expect(webhookMessages('issue_comment', payload, config({ observeComments: true }), 'agent-bot', () => false)).toHaveLength(1)
    expect(webhookMessages('issue_comment', payload, config(), 'agent-bot', () => false)[0]!.trigger.id)
      .toBe(commentTrigger(comment, { number: 7, isPr: false, url: issue.html_url }, 'conversation', 'agent-bot').id)
  })
  it('accepts a comment without a mention only on a subscribed Thread or when observation is on, and maps review comments', () => {
    const silent = { ...comment, body: 'just reading' }
    const payload = { action: 'created', repository: repo, comment: silent, issue: { number: 7, title: 'Fix it', html_url: issue.html_url } }
    expect(webhookMessages('issue_comment', payload, config(), 'agent-bot', () => false)).toEqual([])
    expect(webhookMessages('issue_comment', payload, config(), 'agent-bot', number => number === 7)).toHaveLength(1)
    expect(webhookMessages('issue_comment', payload, config({ observeComments: true }), 'agent-bot', () => false)).toHaveLength(1)
    const review = { ...comment, id: 101, path: 'src/a.ts', line: 2, in_reply_to_id: 5 }
    const pull = { number: 8, title: 'A PR', html_url: 'https://github.com/acme/widgets/pull/8', user: { login: 'carol' } }
    const found = webhookMessages('pull_request_review_comment', { action: 'created', repository: repo, comment: review, pull_request: pull }, config(), 'agent-bot', () => false)
    expect(found).toHaveLength(1)
    expect(found[0]!.trigger.id).toBe(commentTrigger(review, { number: 8, isPr: true, url: pull.html_url, prAuthor: 'carol' }, 'inline', 'agent-bot').id)
    expect(found[0]!.trigger.text).toContain('src/a.ts:2')
  })
})

describe('GitHub webhook forwarder', () => {
  let dir: string
  let controller: AbortController
  let running: Promise<void> | undefined
  let store: Store | undefined
  beforeEach(() => { dir = mkdtempSync(join(tmpdir(), 'github-webhook-')); controller = new AbortController() })
  afterEach(async () => {
    controller.abort()
    await running
    store?.close()
    rmSync(dir, { recursive: true, force: true })
  })
  /** A fake `gh webhook forward` that prints the extension's ready line, then posts one Issue webhook to --url. */
  function fakeGh(): string {
    const path = join(dir, 'gh')
    const issuePayload = { action: 'opened', repository: repo, issue }
    writeFileSync(path, `#!/usr/bin/env node
const fs = require('node:fs')
const args = process.argv.slice(2)
const url = (args.find(a => a.startsWith('--url=')) ?? '').slice(6)
fs.writeFileSync(${JSON.stringify(join(dir, 'args'))}, args.join('\\n'))
fs.writeFileSync(${JSON.stringify(join(dir, 'pid'))}, String(process.pid))
process.stderr.write('Forwarding Webhook events from GitHub...\\n')
setTimeout(() => { fetch(url, { method: 'POST', headers: { 'x-github-event': 'issues', 'content-type': 'application/json' },
  body: JSON.stringify(${JSON.stringify(issuePayload)}) }).catch(() => {}) }, 50)
setInterval(() => {}, 1000)
`, { mode: 0o755 })
    chmodSync(path, 0o755)
    return path
  }
  async function service(path: string) {
    store = new Store(join(dir, 'db.sqlite'))
    store.saveSettings(SettingsSchema.parse({ sources: { github: { enabled: true,
      config: { repository: 'acme/widgets', cli: path, webhook: true } } } }))
    const board = new HealthBoard()
    const sources = new SourceRegistry(() => store!.settings(), board)
    sources.register(githubKind)
    const assessor: Assessor = { request: vi.fn(async () => {}) }
    const executor: Executor = { start: vi.fn(async () => {}), deliver: vi.fn(async () => {}), stop: vi.fn(async () => {}) }
    const outbox = { send: () => {}, status: () => undefined, withdraw: () => {} }
    const engine = new Engine({ repo: store, scope: sources, policy: () => settingsPolicy(store!.settings(), sources), assessor, executor, outbox })
    const deployment = testDeployment({ github: { cli: path, login: 'agent-bot', noreply: '7+agent-bot@users.noreply.github.com' } })
    const commands = new Commands(() => deployment, {}, controller.signal)
    const deps: SourceContextDeps = { store, engine, outbox: { send: () => {} }, commands, sources, deployment,
      ready: Promise.resolve(), configured: () => true, receive: (trigger: Trigger) => engine.receive(trigger) }
    return { ctx: sourceContextOf(deps, githubKind), board, store, engine }
  }
  it('runs gh webhook forward, reports ready, receives an event, and stops the child on abort', async () => {
    const path = fakeGh()
    const { ctx, board, store: db } = await service(path)
    running = watchWebhook(ctx, controller.signal)
    const expected = issueTrigger(issue, 'agent-bot')
    await vi.waitFor(() => expect(db.triggers.get(expected.id)).toBeDefined(), { timeout: 10_000 })
    expect(board.all.githubWebhook).toMatchObject({ state: 'ready', detail: expect.stringContaining('Listening for GitHub webhook events') })
    await vi.waitFor(() => expect(readFileSync(join(dir, 'pid'), 'utf8')).toMatch(/^\d+$/))
    const pid = Number(readFileSync(join(dir, 'pid'), 'utf8'))
    expect(readFileSync(join(dir, 'args'), 'utf8')).toContain('webhook\nforward')
    expect(readFileSync(join(dir, 'args'), 'utf8')).toContain('--repo=acme/widgets')
    controller.abort(); await running; running = undefined
    await vi.waitFor(() => { expect(() => process.kill(pid, 0)).toThrow() })
    expect(store).toBeDefined()
  }, 20_000)
  it('pauses and stops the forwarder when the webhook switch turns off', async () => {
    const path = fakeGh()
    const { ctx, board, store: db } = await service(path)
    running = watchWebhook(ctx, controller.signal)
    await vi.waitFor(() => expect(board.all.githubWebhook).toMatchObject({ state: 'ready' }), { timeout: 10_000 })
    const pid = Number(readFileSync(join(dir, 'pid'), 'utf8'))
    db.saveSettings(SettingsSchema.parse({ sources: { github: { enabled: true,
      config: { repository: 'acme/widgets', cli: path, webhook: false } } } }))
    await vi.waitFor(() => expect(board.all.githubWebhook).toMatchObject({ state: 'paused', code: 'sourceOff' }), { timeout: 10_000 })
    await vi.waitFor(() => { expect(() => process.kill(pid, 0)).toThrow() })
  }, 20_000)
})

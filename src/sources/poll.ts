/** Shared polling helpers for subscribed threads, overlap-safe cursors, and timer-friendly delays. */
import { liveTicket, type Thread } from '../core/index.ts'
import type { SourceContext } from './host.ts'

/** How long a subscribed Thread with no live Ticket continues to be polled after its last Trigger or Ticket end. */
export const POLL_HORIZON_MS = 14 * 24 * 3600_000
/** True when a subscribed thread has a live ticket or recent activity/completion within `POLL_HORIZON_MS`. */
export function polled(ctx: SourceContext, thread: Thread, now = Date.now()): boolean {
  const tickets = thread.subscriptions.map(id => ctx.tickets.get(id))
  if (tickets.some(ticket => !!ticket && liveTicket(ticket))) return true
  const times = [thread.lastAt ?? thread.createdAt, ...tickets.map(ticket => ticket?.ended?.at ?? '')]
    .map(Date.parse).filter(Number.isFinite)
  return now - Math.max(...times) < POLL_HORIZON_MS
}
/** Steps a poll start timestamp back by 5 seconds so late-arriving remote events are not missed; deterministic trigger IDs deduplicate overlaps. */
export const cursorAt = (started: string): string => new Date(Date.parse(started) - 5000).toISOString()
/**
 * Polls each subscribed Thread of `source` within the horizon independently; records failures on the Thread as `pollError`
 * (unless `stopped()`) and clears `pollError` on success. With `options.rotate` the pending Threads are sorted by key and read
 * from that offset, so a round that stops before the end leaves the next round at the first unread Thread; the return value is
 * that next offset (0 after a complete pass). `options.progress` receives the finished and total counts.
 */
export async function pollThreads(ctx: SourceContext, source: string, stopped: () => boolean, poll: (thread: Thread) => Promise<void>,
  skip: (thread: Thread) => boolean = () => false,
  options: { rotate?: number; progress?: (done: number, total: number) => void; onNext?: (next: number) => void } = {}): Promise<number> {
  const pending = ctx.threads.subscribed(source).filter(thread => !skip(thread) && polled(ctx, thread))
  // A stable order makes the rotation offset meaningful across rounds.
  if (options.rotate !== undefined) pending.sort((a, b) => a.key.localeCompare(b.key))
  const total = pending.length
  const offset = total ? ((options.rotate ?? 0) % total + total) % total : 0
  const ordered = options.rotate === undefined ? pending : [...pending.slice(offset), ...pending.slice(0, offset)]
  const finished = new Set<number>()
  let next = 0
  const nextOffset = (): number => {
    if (!total || finished.size === total) return 0
    const firstUnfinished = ordered.findIndex((_, index) => !finished.has(index))
    return (offset + firstUnfinished) % total
  }
  const changed = () => { options.onNext?.(nextOffset()); options.progress?.(finished.size, total) }
  changed()
  // Threads are independent reads; a bounded pool keeps a large backlog from stretching one poll past its interval (#1521).
  const worker = async (): Promise<void> => {
    while (!stopped()) {
      const index = next++
      const thread = ordered[index]
      if (thread === undefined) return
      try {
        await poll(thread)
        ctx.threads.patch(thread.key, { pollError: undefined })
        finished.add(index)
      } catch (error) {
        if (stopped()) return
        ctx.threads.patch(thread.key, { pollError: String(error) })
        finished.add(index)
      }
      changed()
    }
  }
  await Promise.all(Array.from({ length: Math.min(24, ordered.length) }, worker))
  return nextOffset()
}
/** Waits `ms` or until `signal` aborts using global `setTimeout` so test fake timers can drive polling loops. */
export function pause(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise(resolve => {
    if (signal.aborted) { resolve(); return }
    const stop = () => { clearTimeout(timer); resolve() }
    const timer = setTimeout(() => { signal.removeEventListener('abort', stop); resolve() }, ms)
    signal.addEventListener('abort', stop, { once: true })
  })
}

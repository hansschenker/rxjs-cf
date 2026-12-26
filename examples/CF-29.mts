import { createRequire } from 'node:module'
import { map, share, type Observable } from 'rxjs'

export type Continuation<A, R> = (value: A) => R
export type Cont<R, A> = (k: Continuation<A, R>) => R

export const pure = <R, A>(value: A): Cont<R, A> =>
  k => k(value)

export const bind = <R, A, B>(
  m: Cont<R, A>,
  f: (value: A) => Cont<R, B>
): Cont<R, B> =>
  k => m(value => f(value)(k))

export const orders = [['Desk', 'Hall'], ['Hall', 'Desk']] as const
export type Order = typeof orders[number]
export type Consumer = Order[number]
type Channel = { close: () => void }
type Reply = string | null

// Only the part of the untyped CommonJS js-csp 1.0.1 API used in this experiment.
// This particular channel carries strings. null is reserved for CLOSED.
const csp: {
  CLOSED: null
  chan(): Channel
  putAsync(channel: Channel, ticket: string, done: (accepted: boolean) => void): void
  takeAsync(channel: Channel, resume: (reply: Reply) => void): void
  take(channel: Channel): unknown
  go(worker: () => Generator<unknown, void, Reply>): Channel
} = createRequire(import.meta.url)('js-csp')

const ticketLabel = (id: string) => 'ticket ' + id
const labelReply = (id: Reply) => id === csp.CLOSED ? 'closed' : ticketLabel(id)

export const readLabel = (channel: Channel): Cont<void, string> => {
  const receive: Cont<void, Reply> = k => csp.takeAsync(channel, k)
  return bind(receive, id => pure<void, string>(labelReply(id)))
}

export const readWithGenerator = (channel: Channel): Cont<void, string> => k => {
  csp.go(function* () {
    const id: Reply = yield csp.take(channel)
    k(labelReply(id))
  })
}

// Register both one-shot takes before sending. Only the test harness needs to
// wait for both replies. The channel makes the matching decision.
export const runHandoff = async (
  order: Order,
  makeReader: (channel: Channel) => Cont<void, string> = readLabel
) => {
  const tickets = csp.chan()
  const read = makeReader(tickets)
  const replies = order.map(name => new Promise<readonly [Consumer, string]>(resolve => {
    read(label => resolve([name, label]))
  }))
  csp.putAsync(tickets, 'A', () => tickets.close())
  return Object.fromEntries(await Promise.all(replies))
}

// One subscription to the reader for overlapping observers, with no replay.
export const shareLabels = (tickets$: Observable<string>) =>
  tickets$.pipe(map(ticketLabel), share())

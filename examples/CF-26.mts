import { concatMap, defer, repeat, share, type Observable } from 'rxjs'

// Three tickets are available. Each read supplies one ticket and completes.
// Each print Branch completes when the printer can accept another ticket.
type ReadOne<T> = () => Observable<T>
type Print<T, R> = (ticket: T) => Observable<R>

// 1. Queue · The Loop repeats the read. Arrivals can wait inside concatMap.
export const queueTickets = <T, R>(readOne: ReadOne<T>, print: Print<T, R>) =>
  defer(readOne).pipe(
    repeat(3),
    concatMap(print)
  )

// 2. Pace · The Loop repeats the whole read-and-print cycle.
export const paceReads = <T, R>(readOne: ReadOne<T>, print: Print<T, R>) =>
  defer(readOne).pipe(
    concatMap(print),
    repeat(3)
  )

// 3. Share · Both displays connect before the ticket arrives.
// Share the input and each display starts its own print.
export const shareTickets = <T, R>(tickets$: Observable<T>, print: Print<T, R>) =>
  tickets$.pipe(
    share(),
    concatMap(print)
  )

// Share the output and both displays see the receipt from one print.
export const shareReceipts = <T, R>(tickets$: Observable<T>, print: Print<T, R>) =>
  tickets$.pipe(
    concatMap(print),
    share()
  )

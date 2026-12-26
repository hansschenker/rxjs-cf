import { concat, delay, filter, map, take, type Observable } from 'rxjs'

// Both pass the first ticket. Which one tells concat to start the next batch?
export const finishAfterFirst = <T,>(tickets$: Observable<T>) =>
  tickets$.pipe(take(1))

export const selectFirst = <T,>(tickets$: Observable<T>) =>
  tickets$.pipe(filter((_, index) => index === 0))

// Does a 20 ms delay keep the reader connected for 20 ms longer?
export const takeThenDelay = <T,>(tickets$: Observable<T>) =>
  tickets$.pipe(take(1), delay(20))

export const delayThenTake = <T,>(tickets$: Observable<T>) =>
  tickets$.pipe(delay(20), take(1))

// The same projection can run once per ticket with two different index scopes.
type Project<T, R> = (value: T, index: number) => R

export const mapAfterConcat = <T, R>(
  a$: Observable<T>, b$: Observable<T>, project: Project<T, R>
) => concat(a$, b$).pipe(map(project))

export const mapEachBatch = <T, R>(
  a$: Observable<T>, b$: Observable<T>, project: Project<T, R>
) => concat(a$.pipe(map(project)), b$.pipe(map(project)))

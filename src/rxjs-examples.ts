import { combineLatest, defer, forkJoin, map, switchMap, take, throwIfEmpty, type Observable } from 'rxjs';

export type Revision<T> = Readonly<{ revision: number; value: T }>;
export type Quote<A, B> = Readonly<{ revision: number; a: A; b: B }>;

/** Counterexample: one input, two independently observed derivations. */
export const latestAvailableTotal = (source$: Observable<number>): Observable<number> =>
  combineLatest([source$.pipe(map(x => 2 * x)), source$.pipe(map(x => 3 * x))]).pipe(map(([a,b]) => a + b));

/** Single coherent pure projection; not a universal graph transaction. */
export const coherentTotal = (source$: Observable<number>): Observable<number> =>
  source$.pipe(map(x => ({a: 2 * x, b: 3 * x})), map(({a,b}) => a + b));

/** Each revision owns both one-shot roles. Factories are deferred until connected. */
export const latestCoherentQuote = <T,A,B>(
  source$: Observable<Revision<T>>,
  deriveA: (input: Revision<T>) => Observable<A>,
  deriveB: (input: Revision<T>) => Observable<B>
): Observable<Quote<A,B>> => source$.pipe(
  switchMap(input => forkJoin({
    a: defer(() => deriveA(input)).pipe(take(1), throwIfEmpty(() => new Error('Missing role a'))),
    b: defer(() => deriveB(input)).pipe(take(1), throwIfEmpty(() => new Error('Missing role b')))
  }).pipe(map(({a,b}) => ({revision: input.revision, a, b}))))
);

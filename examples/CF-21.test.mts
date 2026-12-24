// CF-21 — Functional Reactive Programming: Values, Events and Behaviors
// Run npm ci and npm run test:cf21. One virtual frame equals one millisecond.
import { test } from 'node:test'
import { createRequire } from 'node:module'
import { deepStrictEqual as equal } from 'node:assert'
import {
  combineLatest, map, sample, shareReplay, startWith, Subject, withLatestFrom,
  type MonoTypeOperatorFunction, type Observable, type OperatorFunction
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const require = createRequire(import.meta.url)
equal(require('rxjs/package.json').version, '7.8.2')

const clock = () => new TestScheduler((actual, expected) => equal(actual, expected))
const places = { h: 'Home', a: 'A', b: 'B', c: 'C' }

const snapshot = <V,>(value$: Observable<V>): OperatorFunction<unknown, V> =>
  trigger$ => trigger$.pipe(
    withLatestFrom(value$),
    map(([, value]) => value)
  )

const hold = <V,>(initial: V): MonoTypeOperatorFunction<V> =>
  events$ => events$.pipe(
    startWith(initial),
    shareReplay({ bufferSize: 1, refCount: true })
  )

const ballPosition = (position$: Observable<string>, click$: Observable<unknown>) =>
  click$.pipe(snapshot(position$), hold('Home'))

test('1 · A click before the first position is ignored', () => {
  clock().run(({ hot, expectObservable }) => {
    const position$ = hot('---a---', places)
    const click$    = hot('-x---x|')
    expectObservable(ballPosition(position$, click$)).toBe('h----a|', places)
  })
})

test('2 · A late display sees the last clicked position while the mouse moves on', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const position$ = hot('-a---b---c--', places)
    const click$    = hot('---x---x---|')
    const ball$ = ballPosition(position$, click$)
    expectObservable(ball$).toBe('h--a---b---|', places)
    expectObservable(ball$, '------^').toBe('------ab---|', places)
    expectSubscriptions(position$.subscriptions).toBe('^----------!')
    expectSubscriptions(click$.subscriptions).toBe('^----------!')
  })
})

test('3 · Only the last departure disconnects both inputs and resets unfinished state', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const position$ = hot('-a-----b---c--', places)
    const click$    = hot('---x-----x--x|')
    const ball$ = ballPosition(position$, click$)
    expectObservable(ball$, '^----!').toBe('h--a', places)
    expectObservable(ball$, '----^-!').toBe('----a', places)
    // Nobody observes B at 7 ms. The new connection has no position at 9 ms.
    expectObservable(ball$, '--------^').toBe('--------h---c|', places)
    const lifetimes = ['^-----!', '--------^----!']
    expectSubscriptions(position$.subscriptions).toBe(lifetimes)
    expectSubscriptions(click$.subscriptions).toBe(lifetimes)
  })
})

for (const first of ['move', 'click'] as const) {
  test('4 · Same frame, ' + first + ' arrives first', () => {
    const scheduler = clock()
    scheduler.run(({ expectObservable }) => {
      const position$ = new Subject<string>()
      const click$ = new Subject<void>()
      scheduler.schedule(() => position$.next('A'), 1)
      scheduler.schedule(() => {
        if (first === 'move') position$.next('B')
        click$.next()
        if (first === 'click') position$.next('B')
      }, 3)
      scheduler.schedule(() => click$.complete(), 5)
      expectObservable(ballPosition(position$, click$))
        .toBe(first === 'move' ? 'h--b-|' : 'h--a-|', places)
    })
  })
}

test('5 · One projection keeps the reading and its double consistent', () => {
  clock().run(({ hot, expectObservable }) => {
    const reading$ = hot('-a-b----|', { a: 1, b: 2 })
    const double = (n: number) => 2 * n
    const separate$ = combineLatest([reading$, reading$.pipe(map(double))])
    const together$ = reading$.pipe(map(n => [n, double(n)]))
    const pairs = { a: [1, 2], x: [2, 2], b: [2, 4] }
    expectObservable(separate$).toBe('-a-(xb)-|', pairs)
    expectObservable(together$).toBe('-a-b----|', pairs)
  })
})

test('6 · Repeated clicks select A each time with snapshot and only once with sample', () => {
  clock().run(({ hot, expectObservable }) => {
    const position$ = hot('-a-----b---|', places)
    const click$    = hot('---xxx---x-|')
    expectObservable(click$.pipe(snapshot(position$))).toBe('---aaa---b-|', places)
    expectObservable(position$.pipe(sample(click$))).toBe('---a-----b-|', places)
  })
})

test('6 · Placing startWith after replay gives a late display Home before A', () => {
  clock().run(({ hot, expectObservable }) => {
    const selected$ = hot('---a------b|', places)
    const sharedHome$ = selected$.pipe(hold('Home'))
    const privateHome$ = selected$.pipe(
      shareReplay({ bufferSize: 1, refCount: true }),
      startWith('Home')
    )
    expectObservable(sharedHome$).toBe('h--a------b|', places)
    expectObservable(privateHome$).toBe('h--a------b|', places)
    // Both values inside (ha) arrive at 6 ms. Both displays see B at 10 ms.
    expectObservable(sharedHome$, '------^').toBe('------a---b|', places)
    expectObservable(privateHome$, '------^').toBe('------(ha)b|', places)
  })
})

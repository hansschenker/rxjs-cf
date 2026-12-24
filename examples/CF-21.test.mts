// CF-21 — Functional Reactive Programming: Values, Events and Behaviors
// Run npm ci and npm run test:cf21. A virtual frame is one millisecond.
// The dt payload in experiments 7 and 8 gives elapsed model time in seconds.
import { test } from 'node:test'
import { createRequire } from 'node:module'
import { deepStrictEqual as equal, ok } from 'node:assert'
import {
  combineLatest, map, of, sample, scan, shareReplay, skip, startWith, Subject,
  withLatestFrom,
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

// The teaching model uses finite rates and nonnegative durations.
type TimedValue = Readonly<{ value: number, dt: number }>
const integralStep = (previous: number, value: number, dt: number) =>
  previous + value * dt

const integral = (initial = 0): OperatorFunction<TimedValue, number> =>
  scan((total, { value, dt }) => integralStep(total, value, dt), initial)

const steps = {
  a: { value: 4, dt: 0.5 },
  b: { value: 4, dt: 1 },
  c: { value: -2, dt: 0.5 }
}

test('7 · The same velocity contributes twice as much over twice the duration', () => {
  clock().run(({ hot, expectObservable }) => {
    const velocity$ = hot('-a-b-c-|', steps)
    expectObservable(velocity$.pipe(integral(10)))
      .toBe('-x-y-z-|', { x: 12, y: 16, z: 15 })
  })
})

test('7 · A late observer can start a private integral or join the held position', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const velocity$ = hot('-a-b-c-|', steps)
    const position$ = velocity$.pipe(integral(10))
    const shared$ = position$.pipe(hold(10))
    const positions = { h: 10, x: 12, y: 16, z: 15, p: 14, q: 13 }
    expectObservable(shared$).toBe('hx-y-z-|', positions)
    expectObservable(shared$, '--^').toBe('--xy-z-|', positions)
    expectObservable(position$, '--^').toBe('---p-q-|', positions)
    expectSubscriptions(velocity$.subscriptions).toBe(['^------!', '--^----!'])
  })
})

test('8 · With one fixed target, the ball returns home after travelling four pixels', () => {
  // One axis, unit mass, k = 16, no damping. One cycle takes 2π / √k seconds.
  const initial = { x: -1, vx: 0, dt: 0 }
  const target$ = of(0)
  const seconds$ = new Subject<number>()
  const ball$ = seconds$.pipe(
    withLatestFrom(target$),
    scan(({ x, vx }, [dt, target]) => {
      const count = Math.max(1, Math.ceil(dt * 480))
      const h = dt / count
      for (let i = 0; i < count; i++) {
        vx = integralStep(vx, 16 * (target - x), h)
        x = integralStep(x, vx, h)
      }
      return { x, vx, dt }
    }, initial),
    hold(initial)
  )

  const frames: (typeof initial)[] = []
  const distances: number[] = []
  const lateDistances: number[] = []
  const distance$ = ball$.pipe(
    skip(1), // The frame received when joining predates this observer's journey.
    map(({ vx, dt }) => ({ value: Math.abs(vx), dt })),
    integral(),
    startWith(0)
  )
  ball$.subscribe(frame => frames.push(frame))
  distance$.subscribe(d => distances.push(d))
  for (let i = 0; i < 80; i++) {
    if (i === 20) distance$.subscribe(d => lateDistances.push(d))
    seconds$.next((Math.PI / 2) / 80)
  }
  seconds$.complete()

  equal(frames.length, 81)
  equal(frames[0], initial)
  const close = (actual: number, expected: number) =>
    ok(Math.abs(actual - expected) < 0.005, `${actual} differs from ${expected}`)
  close(frames[20].x, 0)
  close(frames[20].vx, 4)
  close(frames[40].x, 1)
  close(frames[40].vx, 0)
  close(frames[80].x, -1)
  close(frames[80].vx, 0)
  close(distances[80], 4)
  equal(lateDistances.length, 61)
  equal(lateDistances[0], 0)
  close(lateDistances[60], distances[80] - distances[20])
})

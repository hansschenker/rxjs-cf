// CF-21 — Functional Reactive Programming: Values, Events and Behaviors
// Run npm ci and npm run test:cf21. A virtual frame is one millisecond.
// The dt payload in experiments 7–11 gives elapsed model time in seconds.
import { test } from 'node:test'
import { createRequire } from 'node:module'
import { deepStrictEqual as equal, ok } from 'node:assert'
import {
  BehaviorSubject, combineLatest, defer, distinctUntilChanged, filter, finalize,
  map, of, pipe, sample, scan, shareReplay, skip, startWith, Subject, switchMap,
  take, withLatestFrom, zip,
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

test('9 · Serial composition passes each accepted value along without waiting for completion', () => {
  const firstFiveDoubledEvens = pipe(
    filter((n: number) => n % 2 === 0),
    map(n => n * 2),
    take(5)
  )
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const numbers$ = cold<number>('-abcdefghijk|', {
      a: 1, b: 2, c: 3, d: 4, e: 5, f: 6, g: 7, h: 8, i: 9, j: 10, k: 11
    })
    expectObservable(numbers$.pipe(firstFiveDoubledEvens))
      .toBe('--b-d-f-h-(j|)', { b: 4, d: 8, f: 12, h: 16, j: 20 })
    expectSubscriptions(numbers$.subscriptions).toBe('^---------!')
  })
})

const velocityToPosition: OperatorFunction<TimedValue, number> =
  pipe(integral(10), hold(10))

test('9 · Standalone pipe and Observable.pipe describe the same position trace and lifetime', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const velocity$ = hot('-a-b-c-|', steps)
    const named$ = velocityToPosition(velocity$)
    const inline$ = velocity$.pipe(integral(10), hold(10))
    equal(velocity$.subscriptions, [])
    const positions = { h: 10, x: 12, y: 16, z: 15 }
    expectObservable(named$).toBe('hx-y-z-|', positions)
    expectObservable(inline$).toBe('hx-y-z-|', positions)
    expectSubscriptions(velocity$.subscriptions).toBe(['^------!', '^------!'])
  })
})

type Ports<A, B> = readonly [Observable<A>, Observable<B>]

const parallel = <A, B, C, D>(left: OperatorFunction<A, B>, right: OperatorFunction<C, D>) =>
  ([a$, c$]: Ports<A, C>): Ports<B, D> => [left(a$), right(c$)]

const trackBoth = parallel(velocityToPosition, velocityToPosition)

test('10 · The ball and car reuse one transformer with independent positions and completion times', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const ballVelocity$ = hot('-a-b-c-|', steps)
    const carVelocity$ = hot('----d----|', { d: { value: -3, dt: 1 } })
    const [ballPosition$, carPosition$] = trackBoth([ballVelocity$, carVelocity$])
    expectObservable(ballPosition$).toBe('hx-y-z-|', { h: 10, x: 12, y: 16, z: 15 })
    expectObservable(carPosition$).toBe('h---p----|', { h: 10, p: 7 })
    expectSubscriptions(ballVelocity$.subscriptions).toBe('^------!')
    expectSubscriptions(carVelocity$.subscriptions).toBe('^--------!')
  })
})

test('10 · A late car connection misses its first input and survives the ball display leaving', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const ballVelocity$ = hot('-a-b-c-|', steps)
    const carVelocity$ = hot('-d----d--|', { d: { value: -3, dt: 1 } })
    const [ballPosition$, carPosition$] = trackBoth([ballVelocity$, carVelocity$])
    expectObservable(ballPosition$, '^---!').toBe('hx-y', { h: 10, x: 12, y: 16 })
    expectObservable(carPosition$, '--^').toBe('--h---p--|', { h: 10, p: 7 })
    expectSubscriptions(ballVelocity$.subscriptions).toBe('^---!')
    expectSubscriptions(carVelocity$.subscriptions).toBe('--^------!')
  })
})

test('11 · At 4 ms zip pairs by occurrence, while combineLatest pairs by recency', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const ballVelocity$ = hot('-a-b-c-|', steps)
    const carVelocity$ = hot('----d----|', { d: { value: -3, dt: 1 } })
    const [ballPosition$, carPosition$] = trackBoth([ballVelocity$, carVelocity$])

    expectObservable(zip(ballPosition$, carPosition$)).toBe('h---p----|', {
      h: [10, 10], p: [12, 7]
    })
    expectObservable(combineLatest([ballPosition$, carPosition$])).toBe('ha-bcd---|', {
      h: [10, 10], a: [12, 10], b: [16, 10], c: [16, 7], d: [15, 7]
    })
    // The two consumers share each held position, including its upstream integral.
    expectSubscriptions(ballVelocity$.subscriptions).toBe('^------!')
    expectSubscriptions(carVelocity$.subscriptions).toBe('^--------!')
  })
})

for (const current of [false, true]) {
  const source = current ? 'BehaviorSubject(0)' : 'Subject'
  test('12 · Fixed and switched displays select B at 3 ms with ' + source + ' sources', () => {
    const scheduler = clock()
    const connections: Record<'A' | 'B', [number, number][]> = { A: [], B: [] }
    scheduler.run(({ hot, expectObservable, expectSubscriptions }) => {
      const selected$ = hot<'A' | 'B'>('a--b---', { a: 'A', b: 'B' })
      const a = current ? new BehaviorSubject(0) : new Subject<number>()
      const b = current ? new BehaviorSubject(0) : new Subject<number>()

      // Record each connection at the player boundary, including when it closes.
      const track = (id: 'A' | 'B', reports: Observable<number>) => defer(() => {
        const start = scheduler.frame
        return reports.pipe(finalize(() => connections[id].push([start, scheduler.frame])))
      })
      const a$ = track('A', a)
      const b$ = track('B', b)
      const fixed$ = combineLatest([selected$, a$, b$]).pipe(
        map(([id, x, y]) => id === 'A' ? x : y),
        distinctUntilChanged()
      )
      const dynamic$ = selected$.pipe(
        switchMap(id => id === 'A' ? a$ : b$),
        distinctUntilChanged()
      )

      scheduler.schedule(() => b.next(50), 1)
      scheduler.schedule(() => a.next(10), 2)
      scheduler.schedule(() => a.next(11), 4)
      scheduler.schedule(() => b.next(51), 5)

      const positions = { h: 0, x: 10, y: 50, z: 51 }
      const display = '^-----!' // Both displays disconnect at 6 ms.
      expectObservable(fixed$, display).toBe(current ? 'h-xy-z' : '--xy-z', positions)
      expectObservable(dynamic$, display).toBe(current ? 'h-xy-z' : '--x--z', positions)
      expectSubscriptions(selected$.subscriptions).toBe([display, display])
    })
    // The switched A connection closes first. The fixed display retains both.
    equal(connections.A, [[0, 3], [0, 6]])
    equal(connections.B, [[0, 6], [3, 6]])
  })
}

test('13 · Halfway through a cycle, the held sample and the spring disagree', () => {
  // Same initial conditions as experiment 8. Here the exact solution supplies the samples.
  const positionAt = (seconds: number) => -Math.cos(4 * seconds)
  const period = Math.PI / 2
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    // Delivery times are virtual milliseconds. The payloads are seconds of model time.
    const end$ = hot('----e|', { e: period })
    const halfway$ = hot('--h--|', { h: period / 2 })
    const display$ = end$.pipe(map(positionAt), hold(positionAt(0)))

    expectObservable(display$).toBe('a---a|', { a: -1 })
    expectObservable(halfway$.pipe(snapshot(display$))).toBe('--a--|', { a: -1 })
    expectObservable(halfway$.pipe(map(positionAt))).toBe('--b--|', { b: 1 })
    expectSubscriptions(end$.subscriptions).toBe('^----!')
  })
})

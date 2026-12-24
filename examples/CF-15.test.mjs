// From the repository root, run node --test examples/CF-15.test.mjs
import assert from 'node:assert/strict'
import test from 'node:test'
import {
  NEVER, TimeoutError, catchError, concatAll, concatMap, debounce, defer, filter, finalize, map,
  mergeMap, of, repeat, retry, share, startWith, switchAll, switchMap, take, tap,
  throwError, timeout
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { apples$, countApples, createDisplay, createStation, wash } from './CF-15.mjs'

const virtualTime = run => {
  const clock = new TestScheduler(assert.deepEqual)
  return clock.run(helpers => run(clock, helpers))
}

test('CF-15 • the two displays complete on different apples', () => {
  virtualTime((_, { expectObservable }) => {
    const display$ = createDisplay(createStation())
    const counts = { a: 0, b: 1, c: 2 }
    expectObservable(display$).toBe('a 999ms b 999ms (c|)', counts)
    expectObservable(display$, '1500ms ^').toBe('1500ms a 499ms b 999ms (c|)', counts)
  })
})

// Observe work separately from display values. A missing result alone cannot
// distinguish a job that never started from one that started and was cancelled.
const traceConveyor = ({
  buildStation = createStation, buildDisplay = createDisplay, cancelBAt
} = {}) =>
  virtualTime(clock => {
    const loader = [], calls = [], washes = [], station = []
    const displays = { A: [], B: [] }
    const record = log => value => log.push([clock.now(), value])
    const input$ = apples$.pipe(tap({
      next: record(loader),
      complete: () => record(loader)('complete')
    }))
    const trackedWash = apple => {
      record(calls)(apple)
      return defer(() => {
        const span = [apple, clock.now()]
        washes.push(span)
        return wash(apple).pipe(finalize(() => span.push(clock.now())))
      })
    }
    const station$ = buildStation(input$, trackedWash).pipe(tap({
      subscribe: () => record(station)('connected'),
      next: record(station),
      complete: () => record(station)('complete'),
      finalize: () => record(station)('finalized')
    }))
    const display$ = buildDisplay(station$)
    const connect = name => {
      const report = record(displays[name])
      const subscription = display$.subscribe({
        next: report,
        complete: () => report('complete')
      })
      report('subscribe returned')
      return subscription
    }

    assert.deepEqual([loader, calls, washes, station], [[], [], [], []])
    connect('A')
    assert.equal(loader.at(-1)?.[1], 'complete')
    clock.schedule(() => {
      const b = connect('B')
      if (cancelBAt !== undefined) {
        clock.schedule(() => b.unsubscribe(), cancelBAt - clock.now())
      }
    }, 1500)

    // TestScheduler.run flushes before the caller reads these arrays.
    return { loader, calls, washes, station, displays }
  })

test('CF-15 • loading completes synchronously, but only three washes start in order', () => {
  const { loader, calls, washes } = traceConveyor()
  assert.deepEqual(loader, [[0, 'A'], [0, 'B'], [0, 'C'], [0, 'D'], [0, 'complete']])
  assert.deepEqual(calls, [[0, 'A'], [1000, 'B'], [2000, 'C']])
  assert.deepEqual(washes, [['A', 0, 1000], ['B', 1000, 2000], ['C', 2000, 3000]])
})

test('CF-15 • one virtual instant includes delivery, completion and another activation', () => {
  const events = virtualTime(clock => {
    const log = []
    const record = event => log.push([clock.now(), event])
    const station$ = createStation(apples$, apple => wash(apple).pipe(
      tap({ subscribe: () => record(`Start wash ${apple}`) })
    ))
    const display$ = createDisplay(station$)
    const connect = name => display$.subscribe({
      next: count => record(`${name} shows ${count}`),
      complete: () => record(`${name} completes`)
    })
    connect('A')
    clock.schedule(() => connect('B'), 1500)
    return log
  })
  assert.deepEqual(events.filter(([time]) => time === 2000), [
    [2000, 'A shows 2'], [2000, 'A completes'], [2000, 'B shows 1'], [2000, 'Start wash C']
  ])
})

test('CF-15 • capacity limits active washes while the loader still supplies all four IDs', () => {
  // Observe the station on its own so the displays cannot stop it early.
  const starts = flatten => virtualTime(clock => {
    const loaded = [], activations = []
    const trackWash = apple => defer(() => {
      activations.push([apple, clock.now()])
      return wash(apple)
    })
    apples$.pipe(tap(apple => loaded.push(apple)), flatten(trackWash)).subscribe()
    assert.deepEqual(loaded, ['A', 'B', 'C', 'D'])
    return activations
  })
  assert.deepEqual(starts(concatMap), [['A', 0], ['B', 1000], ['C', 2000], ['D', 3000]])
  assert.deepEqual(starts(washApple => mergeMap(washApple, 2)), [
    ['A', 0], ['B', 0], ['C', 1000], ['D', 1000]
  ])
  assert.deepEqual(starts(mergeMap), [['A', 0], ['B', 0], ['C', 0], ['D', 0]])
})

test('CF-15 • map creates four wash descriptions but concatAll activates only three', () => {
  const buildStation = (input$, project) => input$.pipe(map(project), concatAll())
  const queued = traceConveyor()
  const projected = traceConveyor({ buildStation })
  assert.deepEqual(projected.calls, [[0, 'A'], [0, 'B'], [0, 'C'], [0, 'D']])
  assert.deepEqual(projected.washes, queued.washes)
  assert.deepEqual(projected.displays, queued.displays)
})

test('CF-15 • each zero arrives before subscribe returns and each counter is private', () => {
  const { displays } = traceConveyor()
  assert.deepEqual(displays.A, [
    [0, 0], [0, 'subscribe returned'], [1000, 1], [2000, 2], [2000, 'complete']
  ])
  assert.deepEqual(displays.B, [
    [1500, 0], [1500, 'subscribe returned'], [2000, 1], [3000, 2], [3000, 'complete']
  ])
})

test('CF-15 • one station survives the first departure and finalizes without completing', () => {
  assert.deepEqual(traceConveyor().station, [
    [0, 'connected'], [1000, 'A'], [2000, 'B'], [3000, 'C'], [3000, 'finalized']
  ])
})

test('CF-15 • moving share after scan shares the count without replaying it', () => {
  const buildDisplay = station$ => station$.pipe(
    countApples, share(), startWith(0), take(3)
  )
  const original = traceConveyor()
  const changed = traceConveyor({ buildDisplay })
  assert.deepEqual(changed.station, original.station)
  assert.deepEqual(changed.displays.A, original.displays.A)
  assert.deepEqual(changed.displays.B, [
    [1500, 0], [1500, 'subscribe returned'], [2000, 2], [3000, 3], [3000, 'complete']
  ])
})

test('CF-15 • cancelling B mid-wash releases C silently and D stays unstarted', () => {
  const { displays, calls, washes, station } = traceConveyor({ cancelBAt: 2500 })
  assert.deepEqual(displays.B, [[1500, 0], [1500, 'subscribe returned'], [2000, 1]])
  assert.deepEqual(calls, [[0, 'A'], [1000, 'B'], [2000, 'C']])
  assert.deepEqual(washes.at(-1), ['C', 2000, 2500])
  assert.deepEqual(station, [[0, 'connected'], [1000, 'A'], [2000, 'B'], [2500, 'finalized']])
})

test('CF-15 • all five endings finalize once, only four send a terminal notification', () => {
  virtualTime(clock => {
    const observe = source$ => {
      const events = []
      const subscription = source$.pipe(
        finalize(() => events.push([clock.now(), 'finalized']))
      ).subscribe({
        next: value => events.push([clock.now(), value]),
        error: error => events.push([clock.now(), error]),
        complete: () => events.push([clock.now(), 'complete'])
      })
      return { events, subscription }
    }
    const failure = new Error('loader failed')
    const natural = observe(of('A'))
    const failed = observe(throwError(() => failure))
    const limited = observe(apples$.pipe(take(1)))
    const expired = observe(NEVER.pipe(timeout(100)))
    const cancelled = observe(NEVER)
    clock.schedule(() => cancelled.subscription.unsubscribe(), 50)
    clock.flush()

    assert.deepEqual(natural.events, [[0, 'A'], [0, 'complete'], [0, 'finalized']])
    assert.deepEqual(failed.events, [[0, failure], [0, 'finalized']])
    assert.deepEqual(limited.events, natural.events)
    const timeoutError = expired.events[0][1]
    assert.ok(timeoutError instanceof TimeoutError)
    assert.deepEqual(expired.events, [[100, timeoutError], [100, 'finalized']])
    assert.deepEqual(cancelled.events, [[50, 'finalized']])
  })
})

test('CF-15 • repeat and retry reactivate upstream under one downstream subscription', () => {
  const run = (attempt, policy) => {
    let activations = 0
    const events = []
    const result$ = defer(() => attempt(++activations)).pipe(policy)
    assert.equal(activations, 0)
    result$.subscribe({
      next: value => events.push(value),
      complete: () => events.push('complete')
    })
    return { activations, events }
  }

  assert.deepEqual(run(() => apples$.pipe(take(1)), repeat(2)), {
    activations: 2, events: ['A', 'A', 'complete']
  })
  const load = n => n === 1 ? throwError(() => new Error('offline')) : of('A')
  assert.deepEqual(run(load, retry(1)), {
    activations: 2, events: ['A', 'complete']
  })
})

test('CF-15 • a fixed first-order pipeline doubles only the even numbers', () => {
  const accepted = [], results = []
  const result$ = of(1, 2, 3, 4).pipe(
    filter(n => n % 2 === 0),
    tap(n => accepted.push(n)),
    map(n => n * 2)
  )
  assert.deepEqual(accepted, [])
  result$.subscribe(n => results.push(n))
  assert.deepEqual(accepted, [2, 4])
  assert.deepEqual(results, [4, 8])
})

// Order and structure. Reuse the two live position sources from CF-21, experiment 12.
const playerInputs = hot => {
  const selected$ = hot('a--b----|', { a: 'A', b: 'B' })
  const a$ = hot('--x-y---', { x: 10, y: 11 })
  const b$ = hot('-u---v--', { u: 50, v: 51 })
  const positionsFor = id => id === 'A' ? a$ : b$
  return { selected$, a$, b$, positionsFor }
}

test('CF-15 • a higher-order output can deliver two descriptions without connecting either player', () => {
  virtualTime((_, { hot, expectSubscriptions, flush }) => {
    const { selected$, a$, b$, positionsFor } = playerInputs(hot)
    const descriptions = []
    selected$.pipe(map(positionsFor)).subscribe(source => descriptions.push(source))
    expectSubscriptions(a$.subscriptions).toBe([])
    expectSubscriptions(b$.subscriptions).toBe([])
    flush()
    assert.equal(descriptions.length, 2)
    assert.equal(descriptions[0], a$)
    assert.equal(descriptions[1], b$)
  })
})

for (const [name, follow] of [
  ['map + switchAll', (ids$, lookup) => ids$.pipe(map(lookup), switchAll())],
  ['switchMap', (ids$, lookup) => ids$.pipe(switchMap(lookup))]
]) {
  test('CF-15 • ' + name + ' returns numbers and replaces the active Branch at 3 ms', () => {
    virtualTime((_, { hot, expectObservable, expectSubscriptions }) => {
      const { selected$, a$, b$, positionsFor } = playerInputs(hot)
      const position$ = follow(selected$, positionsFor)
      expectObservable(position$, '^-----!').toBe('--x--v', { x: 10, v: 51 })
      expectSubscriptions(selected$.subscriptions).toBe('^-----!')
      expectSubscriptions(a$.subscriptions).toBe('^--!')
      expectSubscriptions(b$.subscriptions).toBe('---^--!')
    })
  })
}

test('CF-15 • debounce replaces a control subscription while the input and output carry numbers', () => {
  virtualTime((_, { hot, cold, expectObservable, expectSubscriptions }) => {
    const values = { a: 1, b: 2 }
    const input$ = hot('-a-b----|', values)
    const first$ = cold('---s|')
    const second$ = cold('--s|')
    const output$ = input$.pipe(debounce(n => n === 1 ? first$ : second$))
    expectObservable(output$).toBe('-----b--|', values)
    expectSubscriptions(first$.subscriptions).toBe('-^-!')
    expectSubscriptions(second$.subscriptions).toBe('---^-!')
  })
})

// Code review exercise. Each request takes 100 ms from its own subscription.
// The business rule requires result 1, a report of failure 2 and no starts for 3 or 4.
const reviewRequests = build => virtualTime((clock, { cold }) => {
  const started = [], cancelled = [], received = []
  const request = id => {
    const response$ = id === 2
      ? cold('100ms #', {}, new Error('Failed 2'))
      : cold('100ms (r|)', { r: `OK ${id}` })
    return response$.pipe(tap({
      subscribe: () => started.push([clock.now(), id]),
      unsubscribe: () => cancelled.push([clock.now(), id])
    }))
  }
  const reportFailure = error => of(error.message)
  build(of(1, 2, 3, 4), request, reportFailure).subscribe({
    next: value => received.push([clock.now(), value]),
    complete: () => received.push([clock.now(), 'complete'])
  })
  return { started, cancelled, received }
})

test('CF-15 • only latest cancels request 2 before its failure can be observed', () => {
  const actual = reviewRequests((ids$, request, reportFailure) => ids$.pipe(
    switchMap(id => request(id).pipe(catchError(reportFailure)))
  ))
  assert.deepEqual(actual, {
    started: [[0, 1], [0, 2], [0, 3], [0, 4]],
    cancelled: [[0, 1], [0, 2], [0, 3]],
    received: [[100, 'OK 4'], [100, 'complete']]
  })
})

test('CF-15 • recovering inside the queue still starts requests 3 and 4', () => {
  const actual = reviewRequests((ids$, request, reportFailure) => ids$.pipe(
    concatMap(id => request(id).pipe(catchError(reportFailure)))
  ))
  assert.deepEqual(actual, {
    started: [[0, 1], [100, 2], [200, 3], [300, 4]],
    cancelled: [],
    received: [[100, 'OK 1'], [200, 'Failed 2'], [300, 'OK 3'], [400, 'OK 4'], [400, 'complete']]
  })
})

test('CF-15 • process in order and stop after reporting the first failure', () => {
  const actual = reviewRequests((ids$, request, reportFailure) => ids$.pipe(
    concatMap(request),
    catchError(reportFailure)
  ))
  assert.deepEqual(actual, {
    started: [[0, 1], [100, 2]],
    cancelled: [],
    received: [[100, 'OK 1'], [200, 'Failed 2'], [200, 'complete']]
  })
})

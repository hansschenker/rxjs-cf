// From the repository root, run node --test examples/CF-15.test.mjs
import assert from 'node:assert/strict'
import test from 'node:test'
import {
  NEVER, TimeoutError, concatAll, defer, finalize, map, of, repeat, retry, share,
  startWith, take, tap, throwError, timeout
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

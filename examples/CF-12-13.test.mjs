// From the repository root, run node --test examples/CF-12-13.test.mjs
import assert from 'node:assert/strict'
import test from 'node:test'
import {
  EMPTY, NEVER, Observable, VirtualTimeScheduler, defer, filter, finalize,
  from, map, mergeMap, of, scan, share, startWith, take, takeUntil, tap, timer
} from 'rxjs'

// Each subscription owns its scheduled readings and releases them on teardown.
// Scheduling completion last preserves input-before-complete at a shared time.
const readings = (clock, pairs, completeAt, failAt) =>
  new Observable(observer => {
    for (const [time, value] of pairs) {
      observer.add(clock.schedule(() => observer.next(value), time))
    }
    if (failAt !== undefined) {
      observer.add(clock.schedule(() => observer.error(new Error('sensor')), failAt))
    }
    observer.add(clock.schedule(() => observer.complete(), completeAt))
  })

const accepted = grams => grams >= 150
const packing = source => source.pipe(filter(accepted), scan(count => count + 1, 0))
const inspection = source => source.pipe(scan((count, grams) => count + Number(accepted(grams)), 0))

const countTrace = (workflow, { cancelAt, failAt } = {}) => {
  const clock = new VirtualTimeScheduler()
  const events = []
  const record = value => events.push([clock.now(), value])
  const source = readings(clock, [[0, 160], [100, 120], [250, 160], [700, 180]], 800, failAt)
  const subscription = workflow(source.pipe(finalize(() => record('released')))).subscribe({
    next: record,
    complete: () => record('complete'),
    error: error => record(error.message)
  })
  if (cancelAt !== undefined) clock.schedule(() => subscription.unsubscribe(), cancelAt)
  clock.flush()
  return events
}

test('CF-12 • rejection preserves state but only one display receives a message', () => {
  const tail = [[250, 2], [700, 3], [800, 'complete'], [800, 'released']]
  assert.deepEqual(countTrace(packing), [[0, 1], ...tail])
  assert.deepEqual(countTrace(inspection), [[0, 1], [100, 1], ...tail])
})

test('CF-12 • cancellation and failure both release the sensor', () => {
  for (const [workflow, prefix] of [[packing, [[0, 1]]], [inspection, [[0, 1], [100, 1]]]]) {
    assert.deepEqual(countTrace(workflow, { cancelAt: 200 }), [...prefix, [200, 'released']])
    assert.deepEqual(countTrace(workflow, { failAt: 300 }), [
      ...prefix, [250, 2], [300, 'sensor'], [300, 'released']
    ])
  }
})

test('CF-12 • a silent control completion and a stop value have different effects', () => {
  const observe = control => {
    const events = []
    of(1, 2).pipe(takeUntil(control)).subscribe({
      next: value => events.push(value),
      complete: () => events.push('complete')
    })
    return events
  }
  assert.deepEqual(observe(EMPTY), [1, 2, 'complete'])
  assert.deepEqual(observe(of(false)), ['complete'])
})

test('CF-13 • delayed activation alone does not give incremental processing', () => {
  const values = [1, 2, 3, 4]
  let calls = 0
  const callsAtTest = []
  const double = n => {
    calls += 1
    return n * 2
  }
  const keep = n => {
    callsAtTest.push(calls)
    return n > 4
  }
  const calculate = () => values.map(double).filter(keep)
  assert.equal(calls, 0)
  assert.deepEqual(calculate(), [6, 8])
  assert.deepEqual(callsAtTest, [4, 4, 4, 4])

  calls = 0
  callsAtTest.length = 0
  const result = []
  const stream = from(values).pipe(map(double), filter(keep))
  assert.equal(calls, 0)
  stream.subscribe(n => result.push(n))
  assert.deepEqual(callsAtTest, [1, 2, 3, 4])
  assert.deepEqual(result, [6, 8])
})

test('CF-13 • count and completion at the return of subscribe are separate observations', () => {
  for (const [stream, expected, complete] of [
    [EMPTY, [], true], [NEVER, [], false], [of(42), [42], true],
    [NEVER.pipe(startWith(42)), [42], false], [NEVER.pipe(take(1)), [], false]
  ]) {
    const values = []
    let completed = false
    const subscription = stream.subscribe({
      next: value => values.push(value),
      complete: () => { completed = true }
    })
    assert.deepEqual([values, completed, subscription.closed], [expected, complete, complete])
    subscription.unsubscribe()
  }
})

test('CF-13 • sharing changes which departure releases an unfinished timer', () => {
  const connections = shared => {
    const clock = new VirtualTimeScheduler()
    const trace = []
    const source = defer(() => {
      trace.push([clock.now(), 'start'])
      return timer(100, clock).pipe(finalize(() => trace.push([clock.now(), 'stop'])))
    })
    const output = shared ? source.pipe(share()) : source
    const first = output.subscribe()
    const second = output.subscribe()
    clock.schedule(() => first.unsubscribe(), 20)
    clock.schedule(() => second.unsubscribe(), 40)
    clock.flush()
    return trace
  }
  assert.deepEqual(connections(false), [[0, 'start'], [0, 'start'], [20, 'stop'], [40, 'stop']])
  assert.deepEqual(connections(true), [[0, 'start'], [40, 'stop']])
})

// Input data uses travel durations. Expected arrivals are specified independently.
const trips = [
  [920, 4430], [1330, 2660], [1730, 4790],
  [5660, 3940], [6040, 3420], [6810, 2510],
  [10640, 4500], [10760, 3540], [10880, 2620]
]

const simulate = (schedule, completeAt, capacity, cancelAt) => {
  const clock = new VirtualTimeScheduler()
  const starts = [], stops = [], deliveries = []
  let active = 0, peak = 0, activeAtOuterCompletion
  const apples = schedule.map(([time, travelMs], index) => [time, { id: index + 1, travelMs }])
  const moveApple = ({ id, travelMs }) => defer(() => {
    starts.push([clock.now(), id])
    active += 1
    peak = Math.max(peak, active)
    return timer(travelMs, clock).pipe(
      map(() => id),
      finalize(() => {
        stops.push([clock.now(), id])
        active -= 1
      })
    )
  })
  const output = readings(clock, apples, completeAt).pipe(
    tap({ complete: () => { activeAtOuterCompletion = active } }),
    mergeMap(moveApple, capacity)
  )
  const record = id => deliveries.push([clock.now(), id])
  const subscription = output.subscribe({ next: record, complete: () => record('complete') })
  if (cancelAt !== undefined) clock.schedule(() => subscription.unsubscribe(), cancelAt)
  clock.flush()
  assert.equal(active, 0)
  return { starts, stops, peak, activeAtOuterCompletion, deliveries }
}

test('CF-13 • nine apples leave three trips active when the input completes', () => {
  const run = simulate(trips, 10880, 3)
  const arrivals = [
    [3990, 2], [5350, 1], [6520, 3], [9320, 6], [9460, 5],
    [9600, 4], [13500, 9], [14300, 8], [15140, 7]
  ]
  assert.deepEqual(run.starts, trips.map(([time], index) => [time, index + 1]))
  assert.deepEqual([run.peak, run.activeAtOuterCompletion], [3, 3])
  assert.deepEqual(run.deliveries, [...arrivals, [15140, 'complete']])
  assert.deepEqual(run.stops, arrivals)
  assert.deepEqual(simulate(trips, 10880), run)
})

const busy = [...trips.slice(0, 3), [1800, 500]]

test('CF-13 • a fourth apple distinguishes bounded from unlimited overlap', () => {
  const limited = simulate(busy, 1900, 3)
  const unlimited = simulate(busy, 1900)
  assert.deepEqual([limited.peak, limited.starts[3]], [3, [3990, 4]])
  assert.deepEqual([unlimited.peak, unlimited.starts[3]], [4, [1800, 4]])
  const tail = [[5350, 1], [6520, 3], [6520, 'complete']]
  assert.deepEqual(limited.deliveries, [[3990, 2], [4490, 4], ...tail])
  assert.deepEqual(unlimited.deliveries, [[2300, 4], [3990, 2], ...tail])
})

test('CF-13 • cancellation releases the active trips and prevents the queued start', () => {
  const run = simulate(busy, 1900, 3, 2000)
  assert.deepEqual(run.starts, [[920, 1], [1330, 2], [1730, 3]])
  assert.deepEqual(run.stops, [[2000, 1], [2000, 2], [2000, 3]])
  assert.deepEqual(run.deliveries, [])
})

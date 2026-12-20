// From the repository root, run node --test examples/CF-14.test.mjs
import assert from 'node:assert/strict'
import test from 'node:test'
import {
  NEVER, Observable, VirtualTimeScheduler, defer, filter, finalize,
  ignoreElements, map, merge, mergeAll, of, takeUntil, timer
} from 'rxjs'

const selectUntil = (accept, stop$) => source$ =>
  source$.pipe(filter(accept), takeUntil(stop$))

const atLeast150 = grams => grams >= 150
const eitherSignal = (manual$, deadline$) => merge(manual$, deadline$)
const sourcesAsValues = (manual$, deadline$) => of(manual$, deadline$)
const flattened = (manual$, deadline$) => sourcesAsValues(manual$, deadline$).pipe(mergeAll())

// Replay the four readings from CF-12. All times are relative to subscription.
const readings = clock => new Observable(observer => {
  for (const [time, grams] of [[0, 160], [100, 120], [250, 160], [700, 180]]) {
    observer.add(clock.schedule(() => observer.next(grams), time))
  }
  observer.add(clock.schedule(() => observer.complete(), 800))
})

const run = ({
  accept = atLeast150,
  combine = eitherSignal,
  manual = clock => timer(200, clock).pipe(map(() => 'pressed')),
  cancelAt
} = {}) => {
  const clock = new VirtualTimeScheduler()
  const connections = { sensor: [], manual: [], deadline: [] }
  const track = (name, source$) => defer(() => {
    const span = [clock.now()]
    connections[name].push(span)
    return source$.pipe(finalize(() => span.push(clock.now())))
  })
  const checked = []
  const events = []
  const weights$ = track('sensor', readings(clock))
  const manual$ = track('manual', manual(clock))
  const deadline$ = track('deadline', timer(500, clock))
  const stop$ = combine(manual$, deadline$)
  const pack = selectUntil(grams => {
    checked.push([clock.now(), grams])
    return accept(grams)
  }, stop$)
  const packed$ = weights$.pipe(pack)
  assert.deepEqual(connections, { sensor: [], manual: [], deadline: [] })
  assert.deepEqual(checked, [])

  const record = value => events.push([clock.now(), value])
  const subscription = packed$.subscribe({
    next: record,
    complete: () => record('complete'),
    error: error => record(error.message)
  })
  if (cancelAt !== undefined) clock.schedule(() => subscription.unsubscribe(), cancelAt)
  clock.flush()
  return { events, checked, connections }
}

test('CF-14 • one predicate can report a decision or select a reading', () => {
  const weights$ = of(160, 120, 160, 180)
  const decisions = [], accepted = []
  const keep = filter(atLeast150)
  weights$.pipe(map(atLeast150)).subscribe(value => decisions.push(value))
  keep(weights$).subscribe(value => accepted.push(value))
  assert.deepEqual(decisions, [true, false, true, true])
  assert.deepEqual(accepted, [160, 160, 180])
})

test('CF-14 • a press completes the output and releases all three subscriptions', () => {
  assert.deepEqual(run(), {
    events: [[0, 160], [200, 'complete']],
    checked: [[0, 160], [100, 120]],
    connections: { sensor: [[0, 200]], manual: [[0, 200]], deadline: [[0, 200]] }
  })
})

test('CF-14 • changing just the function changes admission and preserves lifetime', () => {
  const normal = run()
  const smaller = run({ accept: grams => grams >= 120 })
  assert.deepEqual(smaller.events, [[0, 160], [100, 120], [200, 'complete']])
  assert.deepEqual(smaller.checked, normal.checked)
  assert.deepEqual(smaller.connections, normal.connections)
})

test('CF-14 • with no press the deadline stops the sensor, even after silent manual completion', () => {
  const events = [[0, 160], [250, 160], [500, 'complete']]
  const checked = [[0, 160], [100, 120], [250, 160]]
  const connections = { sensor: [[0, 500]], manual: [[0, 500]], deadline: [[0, 500]] }
  assert.deepEqual(run({ manual: () => NEVER }), { events, checked, connections })
  const silent = run({ manual: clock => timer(200, clock).pipe(ignoreElements()) })
  assert.deepEqual(silent, { events, checked, connections: { ...connections, manual: [[0, 200]] } })
})

test('CF-14 • delivering a source as the first signal prevents the sensor from starting', () => {
  assert.deepEqual(run({ combine: sourcesAsValues }), {
    events: [[0, 'complete']],
    checked: [],
    connections: { sensor: [], manual: [], deadline: [] }
  })
})

test('CF-14 • mergeAll connects to the sources carried by of', () => {
  for (const policy of [{}, { manual: () => NEVER }]) {
    assert.deepEqual(run({ ...policy, combine: flattened }), run(policy))
  }
})

test('CF-14 • consumer cancellation releases the same resources without completion', () => {
  assert.deepEqual(run({ cancelAt: 150 }), {
    events: [[0, 160]],
    checked: [[0, 160], [100, 120]],
    connections: { sensor: [[0, 150]], manual: [[0, 150]], deadline: [[0, 150]] }
  })
})

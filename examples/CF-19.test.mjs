// CF-19 · Run with node --test examples/CF-19.test.mjs
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import {
  buffer, debounceTime, exhaustMap, filter, map, of, repeat, retry, sample,
  share, skipUntil, switchMap, timeout,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { runInspections, runSignals, totalUntil } from './CF-19.mjs'

const require = createRequire(import.meta.url)
assert.equal(require('rxjs/package.json').version, '7.8.2')
const run = scenario => new TestScheduler(assert.deepStrictEqual).run(scenario)
const readings = [[10, 2], [20, 3]]
const stopped = { readings, readerEnd: [25, 'cancel'], controlEnd: 25 }
const [stop, silentControl, failure, cancellation] = runSignals()

test('false stops the reader and lets reduce deliver the partial total', () => {
  assert.deepEqual(stop, {
    ...stopped, action: 'control$.next(false)', output: [[25, 'next', 5], [25, 'complete']],
  })
})

test('a control that completes without a value leaves the reader connected', () => {
  assert.deepEqual(silentControl, {
    action: 'control$.complete()', readings: [...readings, [30, 7]],
    readerEnd: [40, 'complete'], controlEnd: 25, output: [[40, 'next', 12], [40, 'complete']],
  })
})

test('a control error releases the reader and reaches the display without a total', () => {
  assert.deepEqual(failure, {
    ...stopped, action: 'control$.error(err)', output: [[25, 'error', 'control failed']],
  })
})

test('unsubscribing releases both connections silently', () => {
  assert.deepEqual(cancellation, {
    ...stopped, action: 'subscription.unsubscribe()', output: [],
  })
})

const reader = cold => cold('10ms a 9ms b 9ms c 9ms |', { a: 2, b: 3, c: 7 })

test('changing the payload leaves the stop time and total unchanged', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    for (const value of [false, true, 0, null, undefined, { clientX: 18 }]) {
      const values$ = reader(cold)
      const control$ = cold('25ms s', { s: value })
      expectObservable(values$.pipe(totalUntil(control$))).toBe('25ms (x|)', { x: 5 })
      expectSubscriptions(values$.subscriptions).toBe('^ 24ms !')
      expectSubscriptions(control$.subscriptions).toBe('^ 24ms !')
    }
  })
})

test('one shared click carries a coordinate and stops a total while later clicks still reach the map', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const clicks = cold('25ms x 9ms y 4ms |', { x: { clientX: 18 }, y: { clientX: 42 } })
    const clicks$ = clicks.pipe(share())
    const values$ = reader(cold)
    expectObservable(clicks$.pipe(map(click => click.clientX))).toBe('25ms x 9ms y 4ms |', { x: 18, y: 42 })
    expectObservable(values$.pipe(totalUntil(clicks$))).toBe('25ms (x|)', { x: 5 })
    expectSubscriptions(values$.subscriptions).toBe('^ 24ms !')
    expectSubscriptions(clicks.subscriptions).toBe('^ 39ms !')
  })
})

test('one click opens a gate, samples a reading and releases a batch', () => {
  run(({ cold, hot, expectObservable }) => {
    const click$ = hot('25ms x', { x: { clientX: 18 } })
    const values$ = reader(cold)
    expectObservable(values$.pipe(skipUntil(click$))).toBe('30ms a 9ms |', { a: 7 })
    expectObservable(values$.pipe(sample(click$))).toBe('25ms b 14ms |', { b: 3 })
    expectObservable(values$.pipe(buffer(click$))).toBe('25ms x 14ms (y|)', { x: [2, 3], y: [7] })
  })
})

test('moving the first press past the last crate changes the total while the coordinate stays at 18', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const click = { x: { clientX: 18 } }
    for (const [time, total] of [[25, 5], [35, 12]]) {
      const clicks$ = cold(time + 'ms x', click).pipe(share())
      const values$ = reader(cold)
      expectObservable(clicks$.pipe(map(c => c.clientX)), '40ms !')
        .toBe(time + 'ms x', { x: 18 })
      expectObservable(values$.pipe(totalUntil(clicks$))).toBe(time + 'ms (x|)', { x: total })
      expectSubscriptions(values$.subscriptions).toBe('^ ' + (time - 1) + 'ms !')
    }
  })
})

test('a predicate converts a Boolean reading into a stop only when the crate is full', () => {
  run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const sensor$ = hot('25ms f 9ms t', { f: false, t: true })
    const full$ = sensor$.pipe(filter(isFull => isFull))
    const raw = reader(cold)
    const qualified = reader(cold)
    expectObservable(raw.pipe(totalUntil(sensor$))).toBe('25ms (x|)', { x: 5 })
    expectObservable(qualified.pipe(totalUntil(full$))).toBe('35ms (x|)', { x: 12 })
    expectSubscriptions(raw.subscriptions).toBe('^ 24ms !')
    expectSubscriptions(qualified.subscriptions).toBe('^ 34ms !')
  })
})

const events = (trace, name) => trace
  .filter(row => row.connection === name)
  .map(({ ms, event }) => [ms, event])

test('concatMap starts B on A completion, after the reader has already completed', () => {
  const trace = runInspections()
  assert.deepEqual(events(trace, 'Reader'), [
    [0, 'subscribe'], [0, 'next(A)'], [5, 'next(B)'], [8, 'complete'],
  ])
  assert.deepEqual(events(trace, 'Branch A'), [[0, 'subscribe'], [10, 'next(2)'], [20, 'complete']])
  assert.deepEqual(events(trace, 'concatMap'), [[0, 'project(A)'], [20, 'project(B)']])
  assert.deepEqual(trace.filter(row => row.ms === 20).map(row => row.event),
    ['complete', 'project(B)', 'subscribe'])
  assert.deepEqual(events(trace, 'Branch B'), [[20, 'subscribe'], [25, 'next(3)'], [30, 'complete']])
  assert.deepEqual(events(trace, 'Display'), [
    [0, 'subscribe'], [10, 'next(2)'], [25, 'next(3)'], [30, 'complete'],
  ])
})

test('delaying only A completion moves the start of B by the same amount', () => {
  const trace = runInspections({ first: '10ms x 24ms |' })
  assert.deepEqual(events(trace, 'Branch A'), [[0, 'subscribe'], [10, 'next(2)'], [35, 'complete']])
  assert.deepEqual(events(trace, 'Branch B'), [[35, 'subscribe'], [40, 'next(3)'], [45, 'complete']])
})

test('an uncaught inspection error ends delivery without projecting B', () => {
  const trace = runInspections({ first: '10ms x 9ms #' })
  assert.deepEqual(events(trace, 'Display'), [[0, 'subscribe'], [10, 'next(2)'], [20, 'error']])
  assert.deepEqual(events(trace, 'concatMap'), [[0, 'project(A)']])
  assert.deepEqual(events(trace, 'Branch B'), [])
})

test('disconnecting the display cancels A and leaves B unstarted', () => {
  const trace = runInspections({ cancelAt: 15 })
  assert.deepEqual(events(trace, 'Branch A'), [[0, 'subscribe'], [10, 'next(2)'], [15, 'unsubscribe']])
  assert.deepEqual(events(trace, 'Display'), [[0, 'subscribe'], [10, 'next(2)'], [15, 'unsubscribe']])
  assert.deepEqual(events(trace, 'concatMap'), [[0, 'project(A)']])
  assert.deepEqual(events(trace, 'Branch B'), [])
})

test('a competing input replaces the active Branch in switchMap and is ignored in exhaustMap', () => {
  run(({ cold, expectObservable }) => {
    const requests$ = cold('a 4ms b 9ms c 1ms |')
    const response = value => cold('7ms x 2ms |', { x: value })
    expectObservable(requests$.pipe(switchMap(response))).toBe('12ms b 9ms c 2ms |')
    expectObservable(requests$.pipe(exhaustMap(response))).toBe('7ms a 14ms c 2ms |')
  })
})

test('a quiet period releases a pending value and a missed deadline switches to a fallback', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('a 4ms b 9ms |')
    expectObservable(input$.pipe(debounceTime(7))).toBe('12ms b 2ms |')
    const slow$ = cold('10ms a|')
    const deadline = timeout({ first: 6, with: () => of('late') })
    expectObservable(slow$.pipe(deadline)).toBe('6ms (x|)', { x: 'late' })
    expectSubscriptions(slow$.subscriptions).toBe('^ 5ms !')
  })
})

test('retry reacts to error and repeat reacts to successful completion', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const failure$ = cold('2ms a 2ms #')
    const success$ = cold('2ms a 2ms |')
    expectObservable(failure$.pipe(retry(1))).toBe('2ms a 4ms a 2ms #')
    expectObservable(success$.pipe(repeat(2))).toBe('2ms a 4ms a 2ms |')
    expectObservable(success$.pipe(retry(1))).toBe('2ms a 2ms |')
    expectObservable(failure$.pipe(repeat(2))).toBe('2ms a 2ms #')
    for (const source of [failure$, success$]) {
      expectSubscriptions(source.subscriptions).toBe(['^ 4ms !', '^ 4ms !', '5ms ^ 4ms !'])
    }
  })
})

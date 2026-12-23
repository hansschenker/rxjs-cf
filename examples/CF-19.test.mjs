// CF-19 · Run with node --test examples/CF-19.test.mjs
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { buffer, filter, map, sample, share, skipUntil } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { runSignals, totalUntil } from './CF-19.mjs'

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

/**
 * How much input reaches the workflow before it can stop?
 * CF-17 · Run from the repository root with Node.js 22+
 *   npm ci
 *   node --test examples/CF-17.test.mjs
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import {
  SequenceError, asyncScheduler, bufferCount, elementAt, every, filter, find, findIndex,
  first, isEmpty, map, observeOn, reduce, scan, sequenceEqual, share, single, take, takeWhile,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { measure, sum } from './CF-17.mjs'

const require = createRequire(import.meta.url)
assert.equal(require('rxjs/package.json').version, '7.8.2')

// 1. Predict both sides of the workflow for a private range from 1 through 100.
// Each row specifies the operators, source count, source ending, deliveries and timing.
const cases = [
  ['double the first value', [map(n => 2 * n), take(1)], 1, 'cancelled', [2], 'inline'],
  ['first multiple of five', [filter(n => n % 5 === 0), take(1)], 5, 'cancelled', [5], 'inline'],
  ['no match before completion', [filter(n => n > 100), take(1)], 100, 'complete', [], null],
  ['first running sum', [scan(sum, 0), take(1)], 1, 'cancelled', [1], 'inline'],
  ['first full batch', [bufferCount(3), take(1)], 3, 'cancelled', [[1, 2, 3]], 'inline'],
  ['take after the final sum', [reduce(sum, 0), take(1)], 100, 'complete', [5050], 'inline'],
  ['sum of the first three', [take(3), reduce(sum, 0)], 3, 'cancelled', [6], 'inline'],
  ['reschedule before take', [scan(sum, 0), observeOn(asyncScheduler), take(1)], 100, 'complete', [1], 'later'],
  ['reschedule after take', [scan(sum, 0), take(1), observeOn(asyncScheduler)], 1, 'cancelled', [1], 'later'],
]

for (const [name, operators, produced, sourceEnd, values, firstDelivery] of cases) {
  test(name, () => {
    assert.deepEqual(measure(...operators), { produced, sourceEnd, firstDelivery, values, completed: true })
  })
}

// 2. Independent virtual-time examples. One dash advances the clock by 1 ms.
const run = scenario => new TestScheduler((actual, expected) => {
  assert.deepEqual(actual, expected)
}).run(scenario)

test('one unripe apple establishes false and closes the input immediately', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const apples$ = cold('r-u-r-|')
    expectObservable(apples$.pipe(every(apple => apple === 'r'))).toBe('--(f|)', { f: false })
    expectSubscriptions(apples$.subscriptions).toBe('^-!')
  })
})

test('every apple so far is ripe, but true waits for completion', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const apples$ = cold('r-r-r-|')
    expectObservable(apples$.pipe(every(apple => apple === 'r'))).toBe('------(t|)', { t: true })
    expectSubscriptions(apples$.subscriptions).toBe('^-----!')
  })
})

test('scan reports progress and reduce keeps its total private while the input stays open', () => {
  const updates = []
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input$ = cold('a-b-c----', { a: 1, b: 2, c: 3 })
    const cancel = '-------!'
    const add = (total, value) => {
      updates.push(total + value)
      return total + value
    }
    expectObservable(input$.pipe(scan(sum, 0)), cancel).toBe('a-b-c', { a: 1, b: 3, c: 6 })
    expectObservable(input$.pipe(reduce(add, 0)), cancel).toBe('')
    expectSubscriptions(input$.subscriptions).toBe(['^------!', '^------!'])
  })
  assert.deepEqual(updates, [1, 3, 6])
})

// 3. Two readings leave both a partial batch and a running total.
for (const [name, source, cancel, expected] of [
  ['completion releases both results', 'a-b-|', undefined, '----(x|)'],
  ['error discards both results', 'a-b-#', undefined, '----#'],
  ['cancellation discards both results silently', 'a-b---', '----!', ''],
]) {
  test(name, () => {
    run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold(source, { a: 1, b: 2 })
      expectObservable(input$.pipe(bufferCount(3)), cancel).toBe(expected, { x: [1, 2] })
      expectObservable(input$.pipe(reduce(sum, 0)), cancel).toBe(expected, { x: 3 })
      expectSubscriptions(input$.subscriptions).toBe(['^---!', '^---!'])
    })
  })
}

// 4. Each display sees the same values in both arrangements. Count the connections.
for (const [name, shared, lifetimes] of [
  ['private displays each stop their own source', false, ['^!', '^--!']],
  ['the shared source stays connected until the last display leaves', true, ['^--!']],
]) {
  test(name, () => {
    run(({ cold, expectObservable, expectSubscriptions }) => {
      const input$ = cold('-a-b-c-|')
      const readings$ = shared ? input$.pipe(share()) : input$
      expectObservable(readings$.pipe(take(1))).toBe('-(a|)')
      expectObservable(readings$.pipe(take(2))).toBe('-a-(b|)')
      expectSubscriptions(input$.subscriptions).toBe(lifetimes)
    })
  })
}

// 5. The source stays open. Which value lets each operator end its own observation?
const atLeast30 = value => value >= 30
const below30 = value => value < 30
for (const [name, operator, expected, lifetime] of [
  ['elementAt(2) takes the third reading', elementAt(2), '-----(c|)', '^----!'],
  ['first stops on the first match', first(atLeast30), '-----(c|)', '^----!'],
  ['find reports the matching reading', find(atLeast30), '-----(c|)', '^----!'],
  ['findIndex reports its zero-based position', findIndex(atLeast30), '-----(i|)', '^----!'],
  ['isEmpty decides on the first reading', isEmpty(), '-(f|)', '^!'],
  ['takeWhile consumes 30 but excludes it', takeWhile(below30), '-a-b-|', '^----!'],
  ['inclusive takeWhile also delivers 30', takeWhile(below30, true), '-a-b-(c|)', '^----!'],
]) {
  test(name, () => {
    run(({ cold, expectObservable, expectSubscriptions }) => {
      const readings = { a: 10, b: 20, c: 30, d: 40 }
      const input$ = cold('-a-b-c-d', readings)
      expectObservable(input$.pipe(operator)).toBe(expected, { ...readings, i: 2, f: false })
      expectSubscriptions(input$.subscriptions).toBe(lifetime)
    })
  })
}

test('single errors on the second match without delivering the first', () => {
  const trace = []
  run(({ cold, expectSubscriptions }) => {
    const input$ = cold('-a-b-a-c')
    input$.pipe(single(value => value === 'a')).subscribe({
      next: value => trace.push(value),
      error: error => trace.push(error.constructor),
      complete: () => trace.push('complete'),
    })
    expectSubscriptions(input$.subscriptions).toBe('^----!')
  })
  assert.deepEqual(trace, [SequenceError])
})

// 6. Compare corresponding positions even when the arrival times differ.
test('sequenceEqual cancels both open inputs on the first mismatched pair', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const left$ = cold('-a-b---c')
    const right$ = cold('--a--x---d')
    expectObservable(left$.pipe(sequenceEqual(right$))).toBe('-----(f|)', { f: false })
    expectSubscriptions(left$.subscriptions).toBe('^----!')
    expectSubscriptions(right$.subscriptions).toBe('^----!')
  })
})

test('sequenceEqual waits for both completions when all positions match', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const left$ = cold('-a-b-|')
    const right$ = cold('--a-b---|')
    expectObservable(left$.pipe(sequenceEqual(right$))).toBe('--------(t|)', { t: true })
    expectSubscriptions(left$.subscriptions).toBe('^----!')
    expectSubscriptions(right$.subscriptions).toBe('^-------!')
  })
})

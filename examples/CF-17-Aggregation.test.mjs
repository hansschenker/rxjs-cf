// CF-17 · Run with node --test examples/CF-17-Aggregation.test.mjs
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import {
  EMPTY, NEVER, concat, count, from, interval, max, min, of, range, reduce,
  scan, take, takeUntil, timer, toArray,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { runAggregation } from './CF-17-Aggregation.mjs'

const require = createRequire(import.meta.url)
assert.equal(require('rxjs/package.json').version, '7.8.2')
const run = scenario => new TestScheduler(assert.deepStrictEqual).run(scenario)
const sum = (total, value) => total + value
const readings = { a: 4, b: 2, c: 7, d: 5 }
const firstThree = '10ms a 9ms b 9ms c'
const more = firstThree + ' 19ms d'

// 1. Compare completion, error and cancellation at 40 ms. On empty input,
// (x|) means one value followed by completion, even when that value is [].
for (const [name, aggregate, result, emptyTrace, emptyValue] of [
  ['reduce(sum, 0)', reduce(sum, 0), 13, '(x|)', 0],
  ['reduce(sum)', reduce(sum), 13, '|'],
  ['count()', count(), 3, '(x|)', 0],
  ['min()', min(), 2, '|'],
  ['max()', max(), 7, '|'],
  ['toArray()', toArray(), [4, 2, 7], '(x|)', []],
]) {
  test(`${name} waits for completion and respects a three-value boundary`, () => {
    run(({ cold, expectObservable, expectSubscriptions }) => {
      const finished = cold(firstThree + ' 9ms |', readings)
      const failed = cold(firstThree + ' 9ms #', readings)
      const open = cold(more, readings)

      expectObservable(finished.pipe(aggregate)).toBe('40ms (x|)', { x: result })
      expectObservable(cold('|').pipe(aggregate)).toBe(emptyTrace, { x: emptyValue })
      expectObservable(failed.pipe(aggregate)).toBe('40ms #')
      expectObservable(open.pipe(aggregate), '40ms !').toBe('')

      // take(3) completes the aggregate's input as soon as 7 arrives.
      expectObservable(open.pipe(take(3), aggregate)).toBe('30ms (x|)', { x: result })
      expectSubscriptions(open.subscriptions).toBe(['^ 39ms !', '^ 29ms !'])
    })
  })
}

// 2. Running totals are already visible when the same endings occur.
test('scan publishes each update and never repeats the total at completion', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const totals = { a: 4, b: 6, c: 13 }
    const running = scan(sum, 0)
    const finished = cold(firstThree + ' 9ms |', readings)
    const failed = cold(firstThree + ' 9ms #', readings)
    const open = cold(more, readings)

    expectObservable(finished.pipe(running)).toBe(firstThree + ' 9ms |', totals)
    expectObservable(cold('|').pipe(running)).toBe('|')
    expectObservable(failed.pipe(running)).toBe(firstThree + ' 9ms #', totals)
    expectObservable(open.pipe(running), '40ms !').toBe(firstThree, totals)
    expectSubscriptions(open.subscriptions).toBe('^ 39ms !')
  })
})

// 3. Both displays complete at 40 ms. Which signal reaches the accumulator?
const reports = runAggregation()
const updates = [[10, 4], [20, 6], [30, 13]]
for (const [name, before, after] of [
  ['reduce', [[40, 13]], []],
  ['count', [[40, 3]], []],
  ['min', [[40, 2]], []],
  ['max', [[40, 7]], []],
  ['toArray', [[40, [4, 2, 7]]], []],
  ['scan', updates, updates],
]) {
  test(`takeUntil before and after ${name} gives two different input endings`, () => {
    const common = { name, readings: [[10, 4], [20, 2], [30, 7]], complete: 40 }
    assert.deepEqual(reports.filter(row => row.name === name), [
      { ...common, position: 'before', inputEnd: [40, 'complete'], deliveries: before },
      { ...common, position: 'after', inputEnd: [40, 'cancelled'], deliveries: after },
    ])
  })
}

test('both placements disconnect from the live data and control sources at 40 ms', () => {
  run(({ hot, expectObservable, expectSubscriptions }) => {
    const data = hot(more, readings)
    const stop = hot('40ms s')
    expectObservable(data.pipe(takeUntil(stop), reduce(sum, 0))).toBe('40ms (x|)', { x: 13 })
    expectObservable(data.pipe(reduce(sum, 0), takeUntil(stop))).toBe('40ms |')
    expectSubscriptions(data.subscriptions).toBe(['^ 39ms !', '^ 39ms !'])
    expectSubscriptions(stop.subscriptions).toBe(['^ 39ms !', '^ 39ms !'])
  })
})

test('completion of a silent control leaves the data source in charge of the ending', () => {
  run(({ cold, expectObservable }) => {
    const data = cold('a-b-|', { a: 4, b: 2 })
    const stop = cold('-|')
    expectObservable(data.pipe(takeUntil(stop), toArray())).toBe('----(x|)', { x: [4, 2] })
  })
})

test('an immediate stop can deliver one empty array or no array without starting the reader', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const data = cold('-a-b-|')
    const stop = of(false)
    expectObservable(data.pipe(takeUntil(stop), toArray())).toBe('(x|)', { x: [] })
    expectObservable(data.pipe(toArray(), takeUntil(stop))).toBe('|')
    expectSubscriptions(data.subscriptions).toBe([])
  })
})

// 4. A source can supply completion, or an operator can introduce a boundary.
test('of emits each argument and from reads each array item before completing', () => {
  run(({ expectObservable }) => {
    const items = [4, 2, 7]
    expectObservable(of(4, 2, 7).pipe(toArray())).toBe('(x|)', { x: items })
    expectObservable(from(items).pipe(toArray())).toBe('(x|)', { x: items })
    expectObservable(of(items).pipe(toArray())).toBe('(x|)', { x: [items] })
    expectObservable(range(4, 3).pipe(toArray())).toBe('(x|)', { x: [4, 5, 6] })
    expectObservable(EMPTY.pipe(toArray())).toBe('(x|)', { x: [] })
  })
})

test('after the same three readings, an open input withholds the array', () => {
  run(({ expectObservable }) => {
    const open = concat(of(4, 2, 7), NEVER)
    expectObservable(from(open).pipe(toArray()), '40ms !').toBe('')
    expectObservable(open.pipe(take(3), toArray())).toBe('(x|)', { x: [4, 2, 7] })
  })
})

test('one-shot timer finishes on its own, interval requires a boundary', () => {
  run(({ expectObservable }) => {
    expectObservable(timer(10).pipe(toArray())).toBe('10ms (x|)', { x: [0] })
    expectObservable(interval(10).pipe(toArray()), '35ms !').toBe('')
    expectObservable(interval(10).pipe(take(3), toArray())).toBe('30ms (x|)', { x: [0, 1, 2] })
  })
})

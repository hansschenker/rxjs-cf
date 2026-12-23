// CF-17 · Run with node --test examples/CF-17-Combinations.test.mjs
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import {
  combineLatest, combineLatestAll, concat, debounceTime, dematerialize, forkJoin, map,
  merge, mergeMap, repeat, sequenceEqual, takeUntil, zip, zipAll,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { runCombinations } from './CF-17-Combinations.mjs'

const require = createRequire(import.meta.url)
assert.equal(require('rxjs/package.json').version, '7.8.2')
const run = scenario => new TestScheduler(assert.deepStrictEqual).run(scenario)

// 1. Predictions for the shared timeline. Each pair is [time in ms, delivered value].
// All eight observe A from 0 to 20 ms. They disagree about B and about the result.
const reports = runCombinations()
for (const [operator, deliveries, complete, B] of [
  ['race', [[10, 'a']], 20, { start: 0, cancel: 10 }],
  ['withLatestFrom', [], 20, { start: 0, cancel: 20 }],
  ['zip', [[30, ['a', 1]]], 30, { start: 0, cancel: 30 }],
  ['sequenceEqual', [[30, false]], 30, { start: 0, cancel: 30 }],
  ['merge', [[10, 'a'], [30, 1], [40, 2]], 50, { start: 0, complete: 50 }],
  ['concat', [[10, 'a'], [30, 1], [40, 2]], 50, { start: 20, complete: 50 }],
  ['combineLatest', [[30, ['a', 1]], [40, ['a', 2]]], 50, { start: 0, complete: 50 }],
  ['forkJoin', [[50, ['a', 2]]], 50, { start: 0, complete: 50 }],
]) {
  test(`${operator} completes at ${complete} ms with the predicted input lifetimes`, () => {
    assert.deepEqual(reports[operator], {
      inputs: { A: { start: 0, complete: 20 }, B },
      deliveries,
      complete,
    })
  })
}

test('moving the first live B value to 15 ms separates merge from concat', () => {
  run(({ hot, expectObservable, expectSubscriptions }) => {
    const values = { a: 'a', b: 1, c: 2 }
    const a = hot('10ms a 9ms |', values)
    const b = hot('15ms b 24ms c 9ms |', values)
    expectObservable(merge(a, b)).toBe('10ms a 4ms b 24ms c 9ms |', values)
    expectObservable(concat(a, b)).toBe('10ms a 29ms c 9ms |', values)
    expectSubscriptions(b.subscriptions).toBe(['^ 49ms !', '20ms ^ 29ms !'])
  })
})

// 2. No first value from A. B remains open until the observer leaves at 8 ms.
for (const [combine, output, bLifetime] of [
  [forkJoin, '---|', '^--!'],
  [zip, '---|', '^--!'],
  [combineLatest, '', '^-------!'],
]) {
  test(`${combine.name} with an empty input and a silent open input`, () => {
    run(({ cold, expectObservable, expectSubscriptions }) => {
      const a = cold('---|')
      const b = cold('---------')
      expectObservable(combine([a, b]), '--------!').toBe(output)
      expectSubscriptions(a.subscriptions).toBe('^--!')
      expectSubscriptions(b.subscriptions).toBe(bLifetime)
    })
  })
}

// 3. Capture a 7.8.2 discrepancy, not a rule of equality. A = [x], B = [x,y].
// The extra y has already arrived when the shorter input completes first.
for (const [aTrace, bTrace, observed] of [
  ['-x--|', '-x-y--|', true],
  ['-x----|', '-x-y|', false],
]) {
  test(`sequenceEqual in 7.8.2 observes ${observed} for ${aTrace} and ${bTrace}`, () => {
    run(({ cold, expectObservable }) => {
      const result = cold(aTrace).pipe(sequenceEqual(cold(bTrace)))
      expectObservable(result).toBe('------(v|)', { v: observed })
    })
  })
}

// 4. Outer completion activates both Branches.
for (const join of [combineLatestAll, zipAll]) {
  test(`${join.name} collects descriptions until the outer completes`, () => {
    run(({ cold, expectObservable, expectSubscriptions }) => {
      const a = cold('-x|')
      const b = cold('-y|')
      const outer = cold('a-b-|', { a, b })
      expectObservable(outer.pipe(join())).toBe('-----p|', { p: ['x', 'y'] })
      expectSubscriptions(a.subscriptions).toBe('----^-!')
      expectSubscriptions(b.subscriptions).toBe('----^-!')
    })
  })
}

// 5. Other actions triggered by successful completion.
test('map forwards completion without generating an extra value', () => {
  run(({ cold, expectObservable }) => {
    expectObservable(cold('a-b-|').pipe(map(x => x.toUpperCase()))).toBe('A-B-|')
  })
})

test('debounceTime flushes the pending value before the silence period expires', () => {
  run(({ cold, expectObservable }) => {
    expectObservable(cold('a-b-|').pipe(debounceTime(10))).toBe('----(b|)')
  })
})

test('a Branch completion releases capacity after the outer source has ended', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const work = { a: cold('-x-|'), b: cold('-y-|') }
    const requests = cold('ab|')
    expectObservable(requests.pipe(mergeMap(id => work[id], 1))).toBe('-x--y-|')
    expectSubscriptions(requests.subscriptions).toBe('^-!')
    expectSubscriptions(work.a.subscriptions).toBe('^--!')
    expectSubscriptions(work.b.subscriptions).toBe('---^--!')
  })
})

test('repeat(2) reconnects once on successful completion', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input = cold('-a|')
    expectObservable(input.pipe(repeat(2))).toBe('-a-a|')
    expectSubscriptions(input.subscriptions).toBe(['^-!', '--^-!'])
  })
})

// 6. An external signal or an encoded completion can also close an open input.
test('takeUntil consumes the first control value, even false', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const data = cold('-a---b')
    const stop = cold('---s', { s: false })
    expectObservable(data.pipe(takeUntil(stop))).toBe('-a-|')
    expectSubscriptions(data.subscriptions).toBe('^--!')
    expectSubscriptions(stop.subscriptions).toBe('^--!')
  })
})

test('dematerialize turns an encoded completion into an actual completion', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const input = cold('-n-c-n', { n: { kind: 'N', value: 'a' }, c: { kind: 'C' } })
    expectObservable(input.pipe(dematerialize())).toBe('-a-|')
    expectSubscriptions(input.subscriptions).toBe('^--!')
  })
})

// CF-18 · Run with node --test examples/CF-18.test.mjs
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import { defer, map, of, share, switchAll, take, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { initialAndUpdates, runDisplays, updates } from './CF-18.mjs'

const require = createRequire(import.meta.url)
assert.equal(require('rxjs/package.json').version, '7.8.2')
const run = scenario => new TestScheduler(assert.deepStrictEqual).run(scenario)

test('composition leaves a private reader idle until subscription, then push can be synchronous', () => {
  const events = []
  const reader$ = defer(() => {
    events.push('start')
    return of(2, 3)
  })
  const display$ = reader$.pipe(updates)
  assert.deepEqual(events, [])
  display$.subscribe({ next: n => events.push(n), complete: () => events.push('complete') })
  events.push('returned')
  assert.deepEqual(events, ['start', 2, 5, 'complete', 'returned'])
})

test('both policies emit each updated total, only one announces zero', () => {
  assert.deepEqual(runDisplays().slice(0, 2), [
    { policy: 'Updates', connected: 0, readerEnd: ['complete', 30],
      values: [[10, 2], [20, 5]], complete: 30 },
    { policy: 'Initial and updates', connected: 0, readerEnd: ['complete', 30],
      values: [[0, 0], [10, 2], [20, 5]], complete: 30 },
  ])
})

test('the first update cancels the reader, the first announced zero prevents connection', () => {
  assert.deepEqual(runDisplays().slice(2), [
    { policy: 'First update', connected: 0, readerEnd: ['cancel', 10],
      values: [[10, 2]], complete: 10 },
    { policy: 'First reading', connected: null, readerEnd: null,
      values: [[0, 0]], complete: 0 },
  ])
})

test('an empty shipment distinguishes initialization from emission', () => {
  run(({ cold, expectObservable }) => {
    const empty$ = cold('10ms |')
    expectObservable(empty$.pipe(updates)).toBe('10ms |')
    expectObservable(empty$.pipe(initialAndUpdates)).toBe('z 9ms |', { z: 0 })
  })
})

test('a real first reading of zero is still an update', () => {
  run(({ cold, expectObservable }) => {
    const emptyCrate$ = cold('10ms z|', { z: 0 })
    expectObservable(emptyCrate$.pipe(initialAndUpdates)).toBe('z 9ms z|', { z: 0 })
    expectObservable(emptyCrate$.pipe(updates, take(1))).toBe('10ms (z|)', { z: 0 })
  })
})

test('synchronous readers confirm the connection counts for both policies', () => {
  const observe = (entries, ...operators) => {
    let opened = 0
    let delivered = 0
    const values = []
    of(...entries).pipe(
      tap({ subscribe: () => { opened++ }, next: () => { delivered++ } }),
      ...operators,
    ).subscribe(value => values.push(value))
    return { opened, delivered, values }
  }
  assert.deepEqual(observe([2, 3], updates), { opened: 1, delivered: 2, values: [2, 5] })
  assert.deepEqual(observe([2, 3], updates, take(1)), { opened: 1, delivered: 1, values: [2] })
  assert.deepEqual(observe([], updates), { opened: 1, delivered: 0, values: [] })
  assert.deepEqual(observe([2, 3], initialAndUpdates), { opened: 1, delivered: 2, values: [0, 2, 5] })
  assert.deepEqual(observe([2, 3], initialAndUpdates, take(1)), { opened: 0, delivered: 0, values: [0] })
  assert.deepEqual(observe([], initialAndUpdates), { opened: 1, delivered: 0, values: [0] })
})

test('a reader failure ends the display with the same error after its last update', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const fault = new Error('cracked sensor')
    const reader$ = cold('10ms a 9ms #', { a: 2 }, fault)
    expectObservable(reader$.pipe(updates)).toBe('10ms a 9ms #', { a: 2 }, fault)
    expectSubscriptions(reader$.subscriptions).toBe('^ 19ms !')
  })
})

test('a viewer leaving at 15 ms releases its private reader without completing the display', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const reader$ = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 })
    expectObservable(reader$.pipe(updates), '15ms !').toBe('10ms a', { a: 2 })
    expectSubscriptions(reader$.subscriptions).toBe('^ 14ms !')
  })
})

test('switching lists cancels A, resets the counter and lets B finish after selection closes', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const a$ = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 })
    const b$ = cold('10ms c 9ms d 9ms |', { c: 4, d: 1 })
    const choices$ = cold('a 14ms b 2ms |', { a: a$, b: b$ })
    const totals$ = choices$.pipe(map(reader$ => reader$.pipe(updates)), switchAll())
    expectObservable(totals$).toBe('10ms x 14ms y 9ms z 9ms |', { x: 2, y: 4, z: 5 })
    expectSubscriptions(choices$.subscriptions).toBe('^ 17ms !')
    expectSubscriptions(a$.subscriptions).toBe('^ 14ms !')
    expectSubscriptions(b$.subscriptions).toBe('15ms ^ 29ms !')
  })
})

test('moving the counter after the switch carries the earlier shipment total forward', () => {
  run(({ cold, expectObservable }) => {
    const a$ = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 })
    const b$ = cold('10ms c 9ms d 9ms |', { c: 4, d: 1 })
    const choices$ = cold('a 14ms b 2ms |', { a: a$, b: b$ })
    const totals$ = choices$.pipe(switchAll(), updates)
    expectObservable(totals$).toBe('10ms x 14ms y 9ms z 9ms |', { x: 2, y: 6, z: 7 })
  })
})

test('two overlapping displays can share one total without replaying earlier readings', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const reader$ = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 })
    const station$ = reader$.pipe(updates, share())
    expectObservable(station$).toBe('10ms a 9ms b 9ms |', { a: 2, b: 5 })
    expectObservable(station$, '15ms ^').toBe('20ms b 9ms |', { b: 5 })
    expectSubscriptions(reader$.subscriptions).toBe('^ 29ms !')
  })
})

test('a late display with its own counter sees just the second crate', () => {
  run(({ cold, expectObservable, expectSubscriptions }) => {
    const reader$ = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 })
    const perDisplay$ = reader$.pipe(share(), updates)
    expectObservable(perDisplay$).toBe('10ms a 9ms b 9ms |', { a: 2, b: 5 })
    expectObservable(perDisplay$, '15ms ^').toBe('20ms b 9ms |', { b: 3 })
    expectSubscriptions(reader$.subscriptions).toBe('^ 29ms !')
  })
})

// CF-20 — RxJS Operator Responsibilities
// From the repository root, run npm ci and npm run test:cf20.
// Each test has a fresh reader. In virtual time, one frame is one millisecond.
import { test } from 'node:test'
import { createRequire } from 'node:module'
import { deepStrictEqual as equal } from 'node:assert'
import {
  bufferCount, concatMap, exhaustMap, filter, from, map, mergeMap,
  reduce, scan, share, shareReplay, switchMap, take, takeUntil
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const require = createRequire(import.meta.url)
equal(require('rxjs/package.json').version, '7.8.2')

const clock = () => new TestScheduler((actual, expected) => equal(actual, expected))
const sum = (a: number, b: number) => a + b

// 1. Which arrivals reach the counter?
for (const matchesFirst of [true, false]) {
  test(matchesFirst ? '1 · Count three even readings' : '1 · Inspect three arrivals', () => {
    const read: number[] = []
    function* entries() {
      for (let n = 1; n <= 8; n++) {
        read.push(n)
        yield n
      }
    }
    const source$ = from(entries())
    const even = filter((n: number) => n % 2 === 0)
    const out$ = matchesFirst ? source$.pipe(even, take(3))
                              : source$.pipe(take(3), even)
    const seen: number[] = []
    let completed = false
    equal(read, [])
    out$.subscribe({
      next: n => seen.push(n),
      complete: () => { completed = true }
    })
    equal(completed, true)
    equal([read, seen], matchesFirst
      ? [[1, 2, 3, 4, 5, 6], [2, 4, 6]]
      : [[1, 2, 3], [2]])
  })
}

// 2. What reaches the accumulator at 25 ms?
const action = {
  x: 'the notifier emits false',
  '|': 'the notifier completes silently',
  '#': 'the notifier errors',
  '-': 'the display disconnects'
}
for (const [event, finish, discard, live, end] of [
  ['x', '25ms (s|)', '25ms |', '10ms a 9ms s 4ms |', 25],
  ['|', '40ms (t|)', '40ms (t|)', '10ms a 9ms s 9ms t 9ms |', 40],
  ['#', '25ms #', '25ms #', '10ms a 9ms s 4ms #', 25],
  ['-', '', '', '10ms a 9ms s', 25]
] as const) {
  test('2 · At 25 ms, ' + action[event], () => {
    clock().run(({ cold, expectObservable: see, expectSubscriptions: owns }) => {
      const data = cold('10ms a 9ms b 9ms c 9ms |', { a: 2, b: 3, c: 7 })
      const stop = cold('25ms ' + event, { x: false })
      const leave = event === '-' ? '25ms !' : undefined
      const values = { a: 2, s: 5, t: 12 }
      see(data.pipe(takeUntil(stop), reduce(sum, 0)), leave).toBe(finish, values)
      see(data.pipe(reduce(sum, 0), takeUntil(stop)), leave).toBe(discard, values)
      see(data.pipe(takeUntil(stop), scan(sum, 0)), leave).toBe(live, values)
      owns(data.subscriptions).toBe(Array(3).fill('^ ' + (end - 1) + 'ms !'))
      owns(stop.subscriptions).toBe(Array(3).fill('^ 24ms !'))
    })
  })
}

// 3. Which Branch starts, and when does it close?
for (const [policy, output, closeA, lifeB] of [
  ['overlap', '10ms (ab) 6ms |', '^ 19ms !', '5ms ^ 9ms !'],
  ['latest', '10ms b 4ms |', '^ 4ms !', '5ms ^ 9ms !'],
  ['queue', '10ms a 14ms b 4ms |', '^ 19ms !', '20ms ^ 9ms !'],
  ['ignore', '10ms a 9ms |', '^ 19ms !', '']
] as const) {
  test('3 · Competing inspections, ' + policy, () => {
    const scheduler = clock()
    const projected: [string, number][] = []
    scheduler.run(({ cold, expectObservable, expectSubscriptions }) => {
      const ids = cold('a 4ms b 2ms |')
      const a = cold('10ms a 9ms |', { a: 2 })
      const b = cold('5ms b 4ms |', { b: 3 })
      const inspect = (id: string) => {
        projected.push([id, scheduler.now()])
        return id === 'a' ? a : b
      }
      const rules = {
        overlap: mergeMap(inspect), latest: switchMap(inspect),
        queue: concatMap(inspect), ignore: exhaustMap(inspect)
      }
      const result = ids.pipe(rules[policy])
      expectObservable(result).toBe(output, { a: 2, b: 3 })
      expectSubscriptions(ids.subscriptions).toBe('^ 7ms !')
      expectSubscriptions(a.subscriptions).toBe(closeA)
      expectSubscriptions(b.subscriptions).toBe(lifeB || [])
    })
    const expectedB = policy === 'ignore' ? [] : [['b', policy === 'queue' ? 20 : 5]]
    equal(projected, [['a', 0], ...expectedB])
  })
}

// 4. What does a display joining at 15 ms inherit?
for (const [mode, late] of [
  ['shared sum', '20ms s 9ms |'],
  ['private sum', '20ms b 9ms |'],
  ['replay', '15ms a 4ms s 9ms |']
] as const) {
  test('4 · A late display with ' + mode, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const data = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 })
      const out = mode === 'shared sum' ? data.pipe(scan(sum, 0), share())
        : mode === 'private sum' ? data.pipe(share(), scan(sum, 0))
        : data.pipe(scan(sum, 0), shareReplay({ bufferSize: 1, refCount: true }))
      const values = { a: 2, b: 3, s: 5 }
      expectObservable(out).toBe('10ms a 9ms s 9ms |', values)
      expectObservable(out, '15ms ^').toBe(late, values)
      expectSubscriptions(data.subscriptions).toBe('^ 29ms !')
    })
  })
}

// 5. What happens to an unfinished batch?
const outcome = { '|': 'completion', '#': 'error', '-': 'cancellation' }
for (const [ending, expected] of [
  ['|', '-x-y-(z|)'], ['#', '-x-y-#'], ['-', '-x-y']
] as const) {
  test('5 · The last Batch on ' + outcome[ending], () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const data = cold('abcde' + ending, { a: 1, b: 2, c: 3, d: 4, e: 5 })
      const sums = data.pipe(bufferCount(2), map(batch => batch.reduce(sum, 0)))
      expectObservable(sums, ending === '-' ? '-----!' : undefined)
        .toBe(expected, { x: 3, y: 7, z: 5 })
      expectSubscriptions(data.subscriptions).toBe('^----!')
    })
  })
}

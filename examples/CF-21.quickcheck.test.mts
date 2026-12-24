// CF-21 — QuickCheck-style property testing with RxJS 7.8.2
// Run npm ci and npm run test:cf21 from the repository root.
// Patai's discussion starts at https://www.youtube.com/watch?v=_BICQhz6tkM&t=948s
// Experiments 14, 16 and 17 check properties. Experiments 15 and 18 pass
// only if fast-check finds a counterexample and replay confirms the violation.

import { test } from 'node:test'
import { deepStrictEqual as equal, ok } from 'node:assert/strict'
import * as fc from 'fast-check'
import { combineLatest, map, sample, Subject, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { hold, snapshot } from './CF-21.combinators.mjs'

// Change the seed to explore another set of histories. Keep failing seeds and paths
// for replay. A passing run covers only the finite histories we generated.
const options = { seed: 2107, numRuns: 1000 }
const clock = () => new TestScheduler((actual, expected) => equal(actual, expected))

// 14–15. One selection per eligible click. The mouse may repeat a position.
// The stream of selections and the current position answer different questions.
type Point = 'A' | 'B' | 'C'
type Position = Point | 'Home'
type Step = Readonly<{ afterMs: number, action: Point | 'click' }>
type Delivery = readonly [timeMs: number, step: number, value: Position]
type Select = (moves$: Observable<Point>, clicks$: Observable<void>) => Observable<Point>

const selectLatest: Select = (moves$, clicks$) => clicks$.pipe(snapshot(moves$))

// The reference rule uses no RxJS. Array order breaks ties at the same time.
// Step 0 is subscription. Only a click with a previous report earns a delivery.
function predict(steps: readonly Step[]): Delivery[] {
  const log: Delivery[] = [[0, 0, 'Home']]
  let time = 0
  let latest: Point | undefined
  for (const [index, { afterMs, action }] of steps.entries()) {
    time += afterMs
    if (action !== 'click') latest = action
    else if (latest !== undefined) log.push([time, index + 1, latest])
  }
  return log
}

function observe(steps: readonly Step[], select: Select): Delivery[] {
  const timer = clock()
  const log: Delivery[] = []
  const failures: unknown[] = []
  timer.run(() => {
    const moves$ = new Subject<Point>()
    const clicks$ = new Subject<void>()
    let step = 0
    const display = select(moves$, clicks$).pipe(hold<Position>('Home')).subscribe({
      next: value => log.push([timer.frame, step, value]),
      error: err => failures.push(err),
      complete: () => failures.push(new Error('Unexpected completion'))
    })
    let time = 0
    for (const [index, { afterMs, action }] of steps.entries()) {
      time += afterMs
      timer.schedule(() => {
        step = index + 1
        if (action === 'click') clicks$.next()
        else moves$.next(action)
      }, time)
    }
    timer.schedule(() => display.unsubscribe(), time + 1)
  })
  equal(failures, [])
  return log
}

const histories = fc.array(fc.record({
  afterMs: fc.integer({ min: 0, max: 10 }),
  action: fc.constantFrom<Step['action']>('A', 'B', 'C', 'click', 'click')
}), { maxLength: 40 })

const selectionLaw = (select: Select) => fc.property(histories, steps => {
  equal(observe(steps, select), predict(steps))
})

test('14 · Snapshot and hold match every timed delivery in the reference history', () => {
  fc.assert(selectionLaw(selectLatest), options)
})

test('15 · The same rule detects a lost click when sample is substituted', () => {
  const sampleOnce: Select = (moves$, clicks$) => moves$.pipe(sample(clicks$))
  const result = fc.check(selectionLaw(sampleOnce), options)
  ok(result.failed && result.counterexample, 'Expected a counterexample')
  const [steps] = result.counterexample
  const expected = predict(steps)
  const actual = observe(steps, sampleOnce)
  // Identify a missing selection triggered by a second click without a new move.
  const delivered = new Set(actual.map(([, step]) => step))
  ok(expected.some(([, step]) => step >= 2 &&
    steps[step - 2].action === 'click' && !delivered.has(step)))
  ok(actual.length < expected.length)
  equal(actual.at(-1)?.[2], expected.at(-1)?.[2]) // Checking only the end would miss it.
  console.log('Lost selection', { steps, expected, actual, shrinks: result.numShrinks })
})

// 16. Two displays share both inputs. Their departure order varies.
// Both sources stay unfinished, so leaving the session resets the held value.
test('16 · Share until the last display leaves, then start the next session at Home', () => {
  const gap = fc.integer({ min: 1, max: 25 })
  fc.assert(fc.property(gap, gap, gap, gap, (delay, stayA, stayB, pause) => {
    const join = 2 + delay
    const leaveA = join + stayA
    const leaveB = join + stayB
    const last = Math.max(leaveA, leaveB)
    const restart = last + pause
    const timer = clock()
    timer.run(({ hot, expectSubscriptions, expectObservable }) => {
      const moves$ = hot<Point>('-a', { a: 'A' })
      const clicks$ = hot<void>('--x', { x: undefined })
      const ball$ = clicks$.pipe(snapshot(moves$), hold<Position>('Home'))
      const span = (start: number, end: number) =>
        '-'.repeat(start) + '^' + '-'.repeat(end - start - 1) + '!'
      const values = { h: 'Home', a: 'A' }
      expectObservable(ball$, span(0, leaveA)).toBe('h-a', values)
      expectObservable(ball$, span(join, leaveB)).toBe('-'.repeat(join) + 'a', values)
      expectObservable(ball$, span(restart, restart + 2)).toBe('-'.repeat(restart) + 'h', values)
      const sessions = [span(0, last), span(restart, restart + 2)]
      expectSubscriptions(moves$.subscriptions).toBe(sessions)
      expectSubscriptions(clicks$.subscriptions).toBe(sessions)
    })
  }), options)
})

// 17–18. Every delivered pair must be consistent, even within a single virtual instant.
// A count check prevents a silent workflow from satisfying "every pair" by default.
type Pair = readonly [number, number]
type Pairing = (input$: Observable<number>) => Observable<Pair>
const together: Pairing = input$ => input$.pipe(map(n => [n, 2 * n] as const))
const separate: Pairing = input$ => combineLatest([input$, input$.pipe(map(n => 2 * n))])
const consistent = ([x, y]: Pair) => y === 2 * x
function collect(values: readonly number[], pair: Pairing) {
  const input$ = new Subject<number>()
  const pairs: Pair[] = []
  const failures: unknown[] = []
  const connection = pair(input$).subscribe({
    next: value => pairs.push(value),
    error: err => failures.push(err),
    complete: () => failures.push(new Error('Unexpected completion'))
  })
  for (const value of values) input$.next(value)
  connection.unsubscribe()
  equal(failures, [])
  return pairs
}

const readings = fc.array(fc.integer({ min: 0, max: 50 }), { maxLength: 25 })
const pairLaw = (pair: Pairing) => fc.property(readings, values => {
  const pairs = collect(values, pair)
  ok(pairs.every(consistent))
  equal(pairs.map(([x]) => x), values)
})

test('17 · A single projection produces exactly one consistent pair per reading', () => {
  fc.assert(pairLaw(together), options)
})

test('18 · Two paths can briefly mix different revisions of the same reading', () => {
  // Check just consistency here, so duplicate but consistent pairs cannot explain failure.
  const result = fc.check(fc.property(
    readings,
    values => collect(values, separate).every(consistent)
  ), options)
  ok(result.failed && result.counterexample, 'Expected an inconsistent pair')
  const [values] = result.counterexample
  const pairs = collect(values, separate)
  ok(pairs.some(p => !consistent(p)))
  const last = values.at(-1)!
  equal(pairs.at(-1), [last, 2 * last])
  console.log('Mixed revisions', { values, pairs, shrinks: result.numShrinks })
})

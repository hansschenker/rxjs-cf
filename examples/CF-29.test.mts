// CF-29 · npm run test:cf29. The conveyor is synchronous. The shared reader uses virtual time.
import test from 'node:test'
import assert from 'node:assert/strict'
import { take } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { acceptWeight, createAppleConveyor, labelWeight } from './CF-29.conveyor.mjs'
import {
  bind, orders, pure, readLabel, readWithGenerator, runHandoff, shareLabels,
  type Cont, type Continuation
} from './CF-29.mjs'

test('Cont · An apple can have different futures after the same inspection', () => {
  type Apple = Readonly<{ id: string, grams: number }>
  const calls: string[] = []
  const apple = { id: 'A', grams: 150 }
  const weigh = (value: Apple) => {
    calls.push(value.id)
    return pure<string, number>(value.grams)
  }
  const inspect = bind(pure<string, Apple>(apple), weigh)
  assert.deepEqual(calls, [])
  assert.equal(inspect(grams => grams >= 140 ? 'pack' : 'divert'), 'pack')
  assert.equal(inspect(grams => grams + ' g'), '150 g')
  assert.deepEqual(calls, ['A', 'A'])
})

test('Cont · The type alone permits zero or two calls to the continuation', () => {
  const skip: Cont<void, number> = () => {}
  const twice: Cont<void, number> = k => {
    k(1)
    k(2)
  }
  const seen: number[] = []
  const record = (value: number) => seen.push(value)
  skip(record)
  assert.deepEqual(seen, [])
  twice(record)
  assert.deepEqual(seen, [1, 2])
})

// Finite witnesses for the three laws. The answer type stays number throughout.
type Step = Cont<number, number>
const unit = (n: number) => pure<number, number>(n)
const double = (n: number) => unit(2 * n)
const addOne = (n: number) => unit(n + 1)
const chooseBoth: Step = k => k(2) + k(5)
const answers: Continuation<number, number>[] = [n => n, n => n * n, n => 10 - n]

test('Cont · Left identity', () => {
  for (const k of answers) assert.equal(bind(unit(3), double)(k), double(3)(k))
})

test('Cont · Right identity', () => {
  for (const k of answers) assert.equal(bind(chooseBoth, unit)(k), chooseBoth(k))
})

test('Cont · Associativity preserves which step runs first', () => {
  const left = bind(bind(chooseBoth, double), addOne)
  const right = bind(chooseBoth, x => bind(double(x), addOne))
  for (const k of answers) {
    assert.equal(left(k), k(5) + k(11))
    assert.equal(right(k), left(k))
  }
})

const clock = () => new TestScheduler(assert.deepEqual)
const sequence = '10ms A 9ms |'
const labels = { A: 'ticket A' }

for (const order of orders) {
  for (const read of [readLabel, readWithGenerator]) {
    test('js-csp · ' + read.name + ' · ' + order[0] + ' requests first', { timeout: 3000 }, async () => {
      const replies = await runHandoff(order, read)
      assert.deepEqual(replies, { [order[0]]: 'ticket A', [order[1]]: 'closed' })
    })
  }

  test('share · ' + order[0] + ' connects first and both observers see A', () => {
    const time = clock()
    const seen: string[] = []
    time.run(({ cold, expectSubscriptions }) => {
      const source$ = cold<string>(sequence)
      const shared$ = shareLabels(source$)
      for (const who of order) {
        shared$.subscribe({
          next: label => seen.push(time.now() + ' ' + who + ' ' + label),
          complete: () => seen.push(time.now() + ' ' + who + ' complete')
        })
      }
      expectSubscriptions(source$.subscriptions).toBe('^ 19ms !')
    })
    assert.deepEqual(seen, [
      '10 ' + order[0] + ' ticket A', '10 ' + order[1] + ' ticket A',
      '20 ' + order[0] + ' complete', '20 ' + order[1] + ' complete'
    ])
  })
}

test('share · A late observer misses A and receives completion', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>(sequence)
    const shared$ = shareLabels(source$)
    expectObservable(shared$).toBe(sequence, labels)
    expectObservable(shared$, '15ms ^').toBe('20ms |')
    expectSubscriptions(source$.subscriptions).toBe('^ 19ms !')
  })
})

test('share · One observer leaves silently. The other keeps the reader connected', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>(sequence)
    const shared$ = shareLabels(source$)
    expectObservable(shared$, '5ms !').toBe('')
    expectObservable(shared$).toBe(sequence, labels)
    expectSubscriptions(source$.subscriptions).toBe('^ 19ms !')
  })
})

test('share · Both leave before A. The last disconnection releases the reader', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const source$ = cold<string>(sequence)
    const shared$ = shareLabels(source$)
    expectObservable(shared$, '5ms !').toBe('')
    expectObservable(shared$, '8ms !').toBe('')
    expectSubscriptions(source$.subscriptions).toBe('^ 7ms !')
  })
})

test('share · A fault terminates both connected observers', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const fault = new Error('Reader failed')
    const source$ = cold<string>('10ms #', {}, fault)
    const shared$ = shareLabels(source$)
    expectObservable(shared$).toBe('10ms #', {}, fault)
    expectObservable(shared$).toBe('10ms #', {}, fault)
    expectSubscriptions(source$.subscriptions).toBe('^ 9ms !')
  })
})

const conveyor = (weights = [100, 150, 200], notation: 'pipe' | 'nested' = 'pipe') => {
  const events: string[] = []
  const labels$ = createAppleConveyor(weights, event => events.push(event), notation)
  const display = {
    next: (label: string) => events.push('display ' + label),
    complete: () => events.push('complete')
  }
  return { labels$, display, events }
}

const composition = ['compose filter', 'compose map']
const activation = ['subscribe map', 'subscribe filter', 'subscribe scale']
const execution = [
  'inspect 100',
  'inspect 150', 'label 150', 'display 150 g',
  'inspect 200', 'label 200', 'display 200 g',
  'complete'
]

test('Conveyor · Composition applies both operators without inspecting a weight', () => {
  const { events } = conveyor()
  assert.deepEqual(events, composition)
})

test('Conveyor · Connect from the display back to the scale, then deliver forwards', () => {
  const { labels$, display, events } = conveyor()
  const link = labels$.subscribe(display)
  assert.deepEqual(events, [...composition, ...activation, ...execution])
  assert.equal(link.closed, true)
})

test('Conveyor · Nested operator calls and pipe produce the same complete trace', () => {
  const nested = conveyor([100, 150, 200], 'nested')
  nested.labels$.subscribe(nested.display)
  assert.deepEqual(nested.events, [...composition, ...activation, ...execution])
})

test('Conveyor · Two private connections reuse the description and repeat the work', () => {
  const { labels$, display, events } = conveyor()
  labels$.subscribe(display)
  labels$.subscribe(display)
  assert.deepEqual(events, [...composition, ...activation, ...execution, ...activation, ...execution])
})

test('Conveyor · take(1) closes the line before the scale offers 200', () => {
  const { labels$, display, events } = conveyor()
  labels$.pipe(take(1)).subscribe(display)
  assert.deepEqual(events, [
    ...composition, ...activation,
    'inspect 100', 'inspect 150', 'label 150', 'display 150 g', 'complete'
  ])
})

test('Conveyor · An empty scale and a rejected reading both complete, only one inspects', () => {
  for (const weights of [[], [149]]) {
    const { labels$, display, events } = conveyor(weights)
    labels$.subscribe(display)
    const inspections = weights.length ? ['inspect 149'] : []
    assert.deepEqual(events, [...composition, ...activation, ...inspections, 'complete'])
  }
})

test('Conveyor · A value-only Cont model agrees on labels and omits completion', () => {
  const select = (grams: number): Cont<void, string> =>
    k => { if (acceptWeight(grams)) k(labelWeight(grams)) }

  for (const weights of [[100, 150, 200], [], [149], [150], [151, 100, 200], [150, 150]]) {
    const scale: Cont<void, number> = k => weights.forEach(grams => k(grams))
    const values: string[] = []
    bind(scale, select)(label => values.push(label))

    const { labels$ } = conveyor(weights)
    const notifications: string[] = []
    labels$.subscribe({
      next: label => notifications.push(label),
      complete: () => notifications.push('complete')
    })
    assert.deepEqual(notifications, [...values, 'complete'])
  }
})

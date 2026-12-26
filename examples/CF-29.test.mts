// CF-29 · npm run test:cf29. Only RxJS delivery times use the virtual clock.
import test from 'node:test'
import assert from 'node:assert/strict'
import { TestScheduler } from 'rxjs/testing'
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

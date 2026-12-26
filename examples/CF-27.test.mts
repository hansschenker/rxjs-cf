// CF-27 · Run with npm run test:cf27. All times are virtual milliseconds.
import test from 'node:test'
import assert from 'node:assert/strict'
import { array, assert as check, integer, property } from 'fast-check'
import { filter, from, map } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  acceptedWeights, add, atLeast, createPrivateTotals, createSharedTotal, weightOf, type Apple
} from './CF-27.mjs'

const clock = () => new TestScheduler(assert.deepEqual)
const sequence = '100ms A 99ms B 99ms C 99ms D 49ms |'
const apples: Record<string, Apple> = {
  A: { id: 'A', grams: 150 },
  B: { id: 'B', grams: 90 },
  C: { id: 'C', grams: 180 },
  D: { id: 'D', grams: 140 }
}

test('Scale · The threshold includes exactly 140 grams', () => {
  assert.equal(weightOf(apples.D), 140)
  assert.equal(atLeast(140)(139), false)
  assert.equal(atLeast(140)(140), true)
  assert.equal(atLeast(140)(141), true)
  assert.equal(add(330, 140), 470)
})

test('Line · B reaches map and stops at filter. C keeps its original arrival time', () => {
  clock().run(({ cold, expectObservable }) => {
    const weights$ = cold<Apple>(sequence, apples).pipe(map(weightOf))
    const grams = { A: 150, B: 90, C: 180, D: 140 }
    expectObservable(weights$).toBe(sequence, grams)
    expectObservable(weights$.pipe(filter(atLeast(140)))).toBe('100ms A 199ms C 99ms D 49ms |', grams)
  })
})

test('Composition · Grouping map and filter preserves the values, timing and completion', () => {
  clock().run(({ cold, expectObservable }) => {
    const scale$ = cold<Apple>(sequence, apples)
    const expected = '100ms A 199ms C 99ms D 49ms |'
    const weights = { A: 150, C: 180, D: 140 }
    expectObservable(scale$.pipe(map(weightOf), filter(atLeast(140)))).toBe(expected, weights)
    expectObservable(scale$.pipe(acceptedWeights)).toBe(expected, weights)
  })
})

test('Line · The full run delivers 150, 330 and 470 before completion at 450 ms', () => {
  clock().run(({ cold, expectObservable }) => {
    const scale$ = cold<Apple>(sequence, apples)
    expectObservable(createSharedTotal(scale$)).toBe('100ms A 199ms C 99ms D 49ms |', {
      A: 150, C: 330, D: 470
    })
  })
})

for (const [createTotals, hall] of [
  [createSharedTotal, { C: 330, D: 470 }],
  [createPrivateTotals, { C: 180, D: 320 }]
] as const) {
  test(`${createTotals.name} · Describing the workflow leaves the scale disconnected`, () => {
    clock().run(({ cold, expectSubscriptions }) => {
      const scale$ = cold<Apple>(sequence, apples)
      createTotals(scale$)
      expectSubscriptions(scale$.subscriptions).toBe([])
    })
  })

  test(`${createTotals.name} · Desk leaves at 350 ms. Hall waits for C and completes at 450 ms`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const scale$ = cold<Apple>(sequence, apples)
      const total$ = createTotals(scale$)
      expectObservable(total$, '350ms !').toBe('100ms A 199ms C', { A: 150, C: 330 })
      expectObservable(total$, '250ms ^').toBe('300ms C 99ms D 49ms |', hall)
      expectSubscriptions(scale$.subscriptions).toBe('^ 449ms !')
    })
  })

  test(`${createTotals.name} · The last display disconnects at 375 ms and cancels D`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const scale$ = cold<Apple>(sequence, apples)
      const total$ = createTotals(scale$)
      expectObservable(total$, '350ms !').toBe('100ms A 199ms C', { A: 150, C: 330 })
      expectObservable(total$, '250ms ^ 124ms !').toBe('300ms C', hall)
      expectSubscriptions(scale$.subscriptions).toBe('^ 374ms !')
    })
  })
}

test('Line · When every apple is too light the only notification is complete', () => {
  clock().run(({ cold, expectObservable }) => {
    const scale$ = cold<Apple>('100ms B 99ms B 249ms |', apples)
    expectObservable(createSharedTotal(scale$)).toBe('450ms |')
  })
})

test('Line · A scale error at 250 ms ends delivery before C and D', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const fault = new Error('Scale disconnected')
    const scale$ = hot<Apple>('100ms A 99ms B 49ms # 49ms C 99ms D 49ms |', apples, fault)
    const total$ = createSharedTotal(scale$)
    expectObservable(total$).toBe('100ms A 149ms #', { A: 150 }, fault)
    expectSubscriptions(scale$.subscriptions).toBe('^ 249ms !')
  })
})

test('Line · A value attempted after completion never reaches the display', () => {
  clock().run(({ hot, expectObservable, expectSubscriptions }) => {
    const scale$ = hot<Apple>('100ms A 99ms B 49ms | 49ms C', apples)
    expectObservable(createSharedTotal(scale$)).toBe('100ms A 149ms |', { A: 150 })
    expectSubscriptions(scale$.subscriptions).toBe('^ 249ms !')
  })
})

test('Line · Every displayed total is the sum of accepted weights so far in 100 generated runs', () => {
  check(property(array(integer({ min: 0, max: 400 }), { maxLength: 60 }), grams => {
    const expected: number[] = []
    let sum = 0
    for (const weight of grams) {
      if (weight < 140) continue
      sum += weight
      expected.push(sum)
    }
    const input = grams.map((grams, i) => ({ id: String(i), grams }))
    const actual: number[] = []
    createSharedTotal(from(input)).subscribe(total => actual.push(total))
    assert.deepEqual(actual, expected)
  }), { seed: 27, numRuns: 100 })
})

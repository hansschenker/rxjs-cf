import assert from 'node:assert/strict'
import test from 'node:test'
import {
  EMPTY, NEVER, combineLatest, debounceTime, filter, map, merge,
  startWith, switchMap, withLatestFrom
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// One fresh virtual clock per test. Each marble frame is one millisecond.
const run = scenario => new TestScheduler(assert.deepStrictEqual).run(scenario)
const edits = { a: 'Rx', b: 'R' }
const isValid = text => text.length >= 2

const afterValidEdits = edits$ => edits$.pipe(
  filter(isValid),
  debounceTime(300)
)

const afterAllEdits = edits$ => edits$.pipe(
  debounceTime(300),
  filter(isValid)
)

test('a click can read the held text between edits, even twice', () => {
  run(({ hot, expectObservable }) => {
    const text$ = hot('a 99ms b', edits).pipe(startWith(''))
    const clicks$ = hot('50ms c 199ms c 9ms c')
    const selections$ = clicks$.pipe(
      withLatestFrom(text$),
      map(([, text]) => text)
    )
    expectObservable(selections$).toBe('50ms a 199ms b 9ms b', edits)
  })
})

test('filter alone selects the same text for a fast and a slow deletion', () => {
  run(({ hot, expectObservable }) => {
    for (const history of ['a 99ms b', 'a 399ms b']) {
      expectObservable(hot(history, edits).pipe(filter(isValid))).toBe('a', edits)
    }
  })
})

test('a deletion at 100 ms reaches only the timer placed before the filter', () => {
  run(({ hot, expectObservable }) => {
    const edits$ = hot('a 99ms b', edits)
    expectObservable(afterValidEdits(edits$)).toBe('300ms a', edits)
    expectObservable(afterAllEdits(edits$)).toBe('')
  })
})

test('a deletion at 400 ms arrives after both workflows have released Rx', () => {
  run(({ hot, expectObservable }) => {
    const edits$ = hot('a 399ms b', edits)
    expectObservable(afterValidEdits(edits$)).toBe('300ms a', edits)
    expectObservable(afterAllEdits(edits$)).toBe('300ms a', edits)
  })
})

test('a repeated report resets the deadline even when the text stays the same', () => {
  run(({ hot, expectObservable }) => {
    const edits$ = hot('a 99ms a', edits)
    expectObservable(afterValidEdits(edits$)).toBe('400ms a', edits)
    expectObservable(afterAllEdits(edits$)).toBe('400ms a', edits)
  })
})

test('completion releases a pending valid query before the deadline', () => {
  run(({ hot, expectObservable }) => {
    const edits$ = hot('a 149ms |', edits)
    expectObservable(afterAllEdits(edits$)).toBe('150ms (a|)', edits)
  })
})

test('failure discards pending text and delivers the error', () => {
  run(({ hot, expectObservable }) => {
    const edits$ = hot('a 149ms #', edits)
    expectObservable(afterAllEdits(edits$)).toBe('150ms #')
  })
})

test('one view can cancel its timer while the other still receives Rx', () => {
  run(({ hot, expectObservable, expectSubscriptions }) => {
    const edits$ = hot('a', edits)
    const queries$ = afterAllEdits(edits$)
    const first = '^ 149ms !'
    const second = '^ 349ms !'
    expectObservable(queries$, first).toBe('')
    expectObservable(queries$, second).toBe('300ms a', edits)
    expectSubscriptions(edits$.subscriptions).toBe([first, second])
  })
})

const acceptsOne = text => text.length >= 1
const eligibility = { y: true, n: false }
const changingInputs = hot => ({
  rules$: hot('200ms r', { r: acceptsOne }).pipe(startWith(isValid)),
  text$: hot('a 99ms b', edits)
})

test('changing the rule can make the held text eligible without a new edit', () => {
  run(({ hot, expectObservable }) => {
    const { rules$, text$ } = changingInputs(hot)
    const eligible$ = combineLatest([rules$, text$]).pipe(
      map(([rule, text]) => rule(text))
    )
    expectObservable(eligible$).toBe('y 99ms n 99ms y', eligibility)
  })
})

test('when edits drive validation a new rule alone produces no delivery', () => {
  run(({ hot, expectObservable }) => {
    const { rules$, text$ } = changingInputs(hot)
    const eligibleOnEdit$ = text$.pipe(
      withLatestFrom(rules$),
      map(([text, rule]) => rule(text))
    )
    expectObservable(eligibleOnEdit$).toBe('y 99ms n', eligibility)
  })
})

test('merge interleaves arrivals and map changes the text at those virtual times', () => {
  run(({ hot, expectObservable }) => {
    const edits$ = hot('a 99ms b', edits)
    const suggestions$ = hot('60ms c', { c: 'Linq' })
    const inputs$ = merge(edits$, suggestions$)
    const upper$ = inputs$.pipe(map(text => text.toUpperCase()))
    const times = 'a 59ms c 39ms b'
    expectObservable(inputs$).toBe(times, { ...edits, c: 'Linq' })
    expectObservable(upper$).toBe(times, { a: 'RX', c: 'LINQ', b: 'R' })
  })
})

test('an empty value history leaves the ending of a merge undecided', () => {
  run(({ cold, expectObservable }) => {
    const finite$ = cold('a--|', edits)
    expectObservable(merge(finite$, EMPTY)).toBe('a--|', edits)
    expectObservable(merge(finite$, NEVER), '^----!').toBe('a', edits)
  })
})

test('switching at 2 s cancels the old Branch before the new sample at 3 s', () => {
  run(({ hot, cold, expectObservable, expectSubscriptions }) => {
    const step$ = hot('2s b', { b: 10 }).pipe(startWith(0))
    const still$ = cold('a 2499ms a', { a: 0 })
    const moving$ = cold('1s c 999ms d 999ms e', { c: 12, d: 14, e: 16 })
    const positions$ = hot('2s m', { m: moving$ }).pipe(
      startWith(still$),
      switchMap(branch$ => branch$)
    )
    const view = '^ 5999ms !'
    expectObservable(step$, view).toBe('a 1999ms b', { a: 0, b: 10 })
    expectObservable(positions$, view).toBe('a 2999ms c 999ms d 999ms e', {
      a: 0, c: 12, d: 14, e: 16
    })
    expectSubscriptions(still$.subscriptions).toBe('^ 1999ms !')
    expectSubscriptions(moving$.subscriptions).toBe('2s ^ 3999ms !')
  })
})

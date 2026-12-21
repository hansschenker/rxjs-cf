// CF-15 · What exactly stops when the user says “stop”?
// From the repository root with Node.js 22 or later and RxJS 7.8.2
//   npm ci
//   node --test examples/CF-15-Live-Search.test.mjs
//
// The examples use one subscriber, no sharing and virtual milliseconds.
// The on-demand requests run without a network connection.

import { test } from 'node:test'
import { deepStrictEqual, equal } from 'node:assert/strict'
import {
  catchError, combineLatest, concatMap, debounceTime, map, mergeMap,
  of, Subject, switchMap, takeUntil, withLatestFrom
} from 'rxjs'
import { ajax } from 'rxjs/ajax'
import { TestScheduler } from 'rxjs/testing'
import { confirmThenLeave } from './CF-15-Live-Search.mjs'

function check(description, scenario) {
  test(description, () => {
    const clock = new TestScheduler(deepStrictEqual)
    clock.run(scenario)
  })
}

// 1. Does the Search button initiate work, confirm pending input, or cancel?
// A single click at 4 ms, between inputs a and b, distinguishes the triggers.
check('After both sources have emitted, combineLatest also reacts to typing', ({
  hot, expectObservable
}) => {
  const clicks = hot('----c----|')
  const input =  hot('-a----b--|')
  const queries = combineLatest([clicks, input]).pipe(map(([, text]) => text))
  expectObservable(queries).toBe('----a-b--|')
})

check('Only a click reads the latest text with withLatestFrom', ({
  hot, expectObservable
}) => {
  const clicks = hot('----c----|')
  const input =  hot('-a----b--|')
  const queries = clicks.pipe(withLatestFrom(input), map(([, text]) => text))
  expectObservable(queries).toBe('----a----|')
})

check('With Search as the final stop signal, typing starts the request and Search cancels it', ({
  hot, cold, expectObservable, expectSubscriptions
}) => {
  const input = hot('-a----b--|')
  const click = hot('----c----|')
  const request = cold('-----r|')
  const results = input.pipe(switchMap(() => request), takeUntil(click))
  expectObservable(results).toBe('----|')
  expectSubscriptions(request.subscriptions).toBe('-^--!')
})

// 2. Hold the input and latency fixed. Move only takeUntil.
// The input and control times come from the RxJS Behavior Categories example.
// https://github.com/hansschenker/rxjs-behavior-categories
// a arrives at 0, b at 80. Left alone, b starts at 180 and finishes at 280.
// For each rule we predict both the visible result and the request lifetime.
const releaseAndFinish = (input, stop, search) => input.pipe(
  takeUntil(stop), debounceTime(100), switchMap(search)
)
const discardAndFinish = (input, stop, search) => input.pipe(
  debounceTime(100), takeUntil(stop), switchMap(search)
)
const discardAndCancel = (input, stop, search) => input.pipe(
  debounceTime(100), switchMap(search), takeUntil(stop)
)

function checkStop(name, workflow, stopAt, output, interval) {
  check(name, ({ hot, cold, expectObservable, expectSubscriptions }) => {
    const input = hot('a 79ms b 250ms c')
    const stop = hot(`${stopAt}ms s`)
    const response = cold('100ms (r|)')
    const search = text => {
      equal(text, 'b')
      return response
    }
    expectObservable(workflow(input, stop, search)).toBe(output)
    expectSubscriptions(response.subscriptions).toBe(interval)
  })
}

checkStop('Before debounce at 120 · release b now and finish it',
  releaseAndFinish, 120, '220ms (r|)', '120ms ^ 99ms !')
checkStop('Between debounce and search at 120 · discard b before it starts',
  discardAndFinish, 120, '120ms |', [])
checkStop('After search at 120 · discard b before it starts',
  discardAndCancel, 120, '120ms |', [])
checkStop('Before debounce at 200 · the active request finishes',
  releaseAndFinish, 200, '280ms (r|)', '180ms ^ 99ms !')
checkStop('Between debounce and search at 200 · the active request finishes',
  discardAndFinish, 200, '280ms (r|)', '180ms ^ 99ms !')
checkStop('After search at 200 · cancel the active request',
  discardAndCancel, 200, '200ms |', '180ms ^ 19ms !')

// 3. A possible business rule. Confirm releases a pending query, then stops
// listening for edits. Leaving also cancels any final request in progress.
// No repeat query is requested if there is no pending text at confirmation.
check('Confirm at 120 · report b at 220 and finish, ignoring the edit at 150', ({
  hot, cold, expectObservable, expectSubscriptions
}) => {
  const input = hot('a 79ms b 69ms c')
  const confirm = hot('120ms s')
  const leave = hot('250ms l')
  const request = cold('100ms (r|)')
  const results = confirmThenLeave(input, confirm, leave, q => {
    equal(q, 'b')
    return request
  })
  expectObservable(results).toBe('220ms (r|)')
  expectSubscriptions(request.subscriptions).toBe('120ms ^ 99ms !')
  expectSubscriptions(input.subscriptions).toBe('^ 119ms !')
})
check('Confirm at 120 then leave at 150 · cancel even the final request', ({
  hot, cold, expectObservable, expectSubscriptions
}) => {
  const input = hot('a 79ms b')
  const confirm = hot('120ms s')
  const leave = hot('150ms l')
  const request = cold('100ms (r|)')
  const results = confirmThenLeave(input, confirm, leave, () => request)
  expectObservable(results).toBe('150ms |')
  expectSubscriptions(request.subscriptions).toBe('120ms ^ 29ms !')
})

// 4. A failure reported as a value and an error notification differ.
check('Recovery inside switchMap permits a later search after failure', ({
  hot, cold, expectObservable, expectSubscriptions
}) => {
  const input = hot('-a---b----|')
  const first = cold('--#')
  const later = cold('--r|')
  const search = q => q === 'a' ? first : later
  const results = input.pipe(switchMap(q =>
    search(q).pipe(catchError(() => of('f')))
  ))
  expectObservable(results).toBe('---f---r--|')
  expectSubscriptions(later.subscriptions).toBe('-----^--!')
})
check('An unhandled request error ends the search without a trailing complete', ({
  hot, cold, expectObservable, expectSubscriptions
}) => {
  const input = hot('-a---b----|')
  const first = cold('--#')
  const later = cold('--r|')
  const results = input.pipe(switchMap(q => q === 'a' ? first : later))
  expectObservable(results).toBe('---#')
  expectSubscriptions(later.subscriptions).toBe([])
})

// 5. Concurrency and cancellation answer different questions.
check('Downstream takeUntil cancels both active mergeMap requests', ({
  hot, cold, expectObservable, expectSubscriptions
}) => {
  const queries = hot('-a-b---|')
  const leave = hot('-----s')
  const request = cold('------r|')
  const results = queries.pipe(mergeMap(() => request), takeUntil(leave))
  expectObservable(results).toBe('-----|')
  expectSubscriptions(request.subscriptions).toBe(['-^---!', '---^-!'])
})

for (const [name, flatten, output, firstInterval, secondIntervals] of [
  ['switchMap replaces A before its rejection', switchMap, '-----b|', '-^-!', ['---^--!']],
  ['concatMap waits for A and never starts B after rejection', concatMap, '-----#', '-^---!', []]
]) {
  check(name, ({ hot, cold, expectObservable, expectSubscriptions }) => {
    const apples = hot('-a-b-|')
    const a = cold('----#')
    const b = cold('--b|')
    const results = apples.pipe(flatten(apple => apple === 'a' ? a : b))
    expectObservable(results).toBe(output)
    expectSubscriptions(a.subscriptions).toBe(firstInterval)
    expectSubscriptions(b.subscriptions).toBe(secondIntervals)
  })
}

// 6. Inspect the producer directly. RxJS ajax runs its real teardown against
// a fake, unfinished XHR. This cannot tell us whether a remote server stopped.
test('Leaving aborts an unfinished RxJS AJAX request without invoking catchError', () => {
  const events = []
  const leave = new Subject()
  const xhr = {
    readyState: 1,
    addEventListener() {},
    open() {},
    setRequestHeader() {},
    send() { events.push('send') },
    abort() { events.push('abort') }
  }
  const request = ajax({ url: '/search', createXHR: () => xhr })
  request.pipe(
    catchError(() => of('recovered')),
    takeUntil(leave)
  ).subscribe({
    next: value => events.push(value),
    error: () => events.push('error'),
    complete: () => events.push('complete')
  })
  leave.next()
  deepStrictEqual(events, ['send', 'complete', 'abort'])
})

test('Explicit unsubscribe sends no terminal notification to the observer', () => {
  const input = new Subject()
  const events = []
  const subscription = input.subscribe({
    next: value => events.push(value),
    error: () => events.push('error'),
    complete: () => events.push('complete')
  })
  input.next('a')
  subscription.unsubscribe()
  input.next('b')
  input.complete()
  deepStrictEqual(events, ['a'])
})

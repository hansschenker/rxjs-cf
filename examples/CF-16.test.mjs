/**
 * What can an observer see, and who ends the subscription?
 * CF-16 · Run from the repository root with Node.js 22+
 *   npm ci
 *   node --test examples/CF-16.test.mjs
 *
 * Erik Meijer, Subject/Observer is Dual to Iterator, pp. 1–2
 * https://csl.stanford.edu/~christos/pldi2010.fit/meijer.duality.pdf
 * https://rxjs.dev/guide/glossary-and-semantics
 */
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRequire } from 'node:module'
import {
  Observable, Subject, asyncScheduler, debounceTime, filter, finalize, from, map, of,
  scheduled, share, take, takeUntil, tap,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  mishearHired, mishearRolls, original, passItOn, play, repairOrder, retell,
} from './CF-16-Whispering-Game.mjs'

const require = createRequire(import.meta.url)
assert.equal(require('rxjs/package.json').version, '7.8.2')

// 1. Direction of communication and timing are independent.
test('from pulls an iterable only on subscription, then pushes synchronously', () => {
  const trace = []
  function* letters() {
    trace.push('pull A')
    yield 'A'
    trace.push('pull B')
    yield 'B'
  }
  const source$ = from(letters())
  assert.deepEqual(trace, [])
  const sub = source$.subscribe({
    next: value => trace.push('push ' + value),
    complete: () => trace.push('complete'),
  })
  trace.push('subscribe returned')
  sub.unsubscribe()
  assert.deepEqual(trace, [
    'pull A', 'push A', 'pull B', 'push B', 'complete', 'subscribe returned',
  ])
  assert.equal(sub.closed, true)
})

test('asyncScheduler leaves time to cancel after subscribe returns', async () => {
  const trace = []
  const sub = scheduled(['A', 'B'], asyncScheduler).subscribe({
    next: value => trace.push(value),
    complete: () => trace.push('complete'),
  })
  assert.equal(sub.closed, false)
  sub.unsubscribe()
  // Allow a separate scheduled sequence to run all the way to completion.
  const other = []
  await new Promise((resolve, reject) => {
    scheduled(['A', 'B'], asyncScheduler).subscribe({
      next: value => other.push(value),
      error: reject,
      complete: resolve,
    })
  })
  assert.deepEqual(other, ['A', 'B'])
  assert.deepEqual(trace, [])
})

// 2. The protocol applies to each subscription separately.
for (const end of ['complete', 'error']) {
  test(end + ' is terminal, and teardown runs exactly once', () => {
    const trace = []
    const source$ = new Observable(observer => {
      observer.next('A')
      if (end === 'complete') observer.complete()
      else observer.error(new Error('failure'))
      // Deliberately attempt to violate the contract.
      observer.next('late')
      observer.complete()
      observer.error(new Error('late'))
      return () => trace.push('teardown')
    })
    const sub = source$.subscribe({
      next: value => trace.push(value),
      error: err => trace.push(err.message),
      complete: () => trace.push('complete'),
    })
    sub.unsubscribe()
    assert.deepEqual(trace, ['A', end === 'complete' ? 'complete' : 'failure', 'teardown'])
  })
}

test('take(1) completes downstream and closes the upstream iterator early', () => {
  const trace = []
  function* letters() {
    try {
      yield 'A'
      trace.push('requested B')
      yield 'B'
    } finally {
      trace.push('iterator closed')
    }
  }
  from(letters()).pipe(
    tap({ complete: () => trace.push('source complete') }),
    take(1),
  ).subscribe({
    next: value => trace.push(value),
    complete: () => trace.push('output complete'),
  })
  assert.deepEqual(trace, ['A', 'output complete', 'iterator closed'])
})

test('share keeps a producer connected while a second observer remains', () => {
  const events = new Subject()
  let teardowns = 0
  const shared$ = events.pipe(finalize(() => teardowns++), share())
  const first = [], second = []
  const a = shared$.subscribe(value => first.push(value))
  const b = shared$.subscribe(value => second.push(value))
  events.next('A')
  a.unsubscribe()
  assert.equal(teardowns, 0)
  events.next('B')
  b.unsubscribe()
  assert.equal(teardowns, 1)
  assert.deepEqual(first, ['A'])
  assert.deepEqual(second, ['A', 'B'])
})

// 3. The same search input can produce different legal outcomes.
// Each test uses a fresh on-demand source. Times are virtual milliseconds.
// Input is 'r' at 0 ms and 'rx' at 100 ms. Silence would release 'rx' at 300 ms.
const searchCases = [
  {
    name: 'ordinary silence releases the latest query at 300 ms',
    source: 'a 99ms b 299ms |',
    expected: '300ms b 99ms |',
    lifetime: '^ 399ms !',
  },
  {
    name: 'source completion flushes the pending query immediately',
    source: 'a 99ms b 49ms |',
    expected: '150ms (b|)',
  },
  {
    name: 'source error discards the pending query',
    source: 'a 99ms b 49ms #',
    expected: '150ms #',
  },
  {
    name: 'explicit cancellation discards the pending query silently',
    cancel: '150ms !',
    expected: '',
  },
  {
    name: 'takeUntil before debounceTime delivers completion to debounceTime',
    position: 'before',
    expected: '150ms (b|)',
  },
  {
    name: 'takeUntil after debounceTime cancels the pending timer',
    position: 'after',
    expected: '150ms |',
  },
  {
    name: 'completion of the control source alone does not trigger takeUntil',
    position: 'after',
    stop: '150ms |',
    source: 'a 99ms b 299ms |',
    expected: '300ms b 99ms |',
    lifetime: '^ 399ms !',
  },
]

for (const scenario of searchCases) {
  test(scenario.name, () => {
    const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
    clock.run(({ cold, expectObservable, expectSubscriptions }) => {
      const values = { a: 'r', b: 'rx' }
      const input$ = cold(scenario.source ?? 'a 99ms b', values)
      const stop$ = cold(scenario.stop ?? '150ms s')
      const debounceQuery = debounceTime(200, clock)
      const close = takeUntil(stop$)
      const output$ = scenario.position === 'before' ? input$.pipe(close, debounceQuery)
        : scenario.position === 'after' ? input$.pipe(debounceQuery, close)
        : input$.pipe(debounceQuery)

      expectObservable(output$, scenario.cancel).toBe(scenario.expected, values)
      expectSubscriptions(input$.subscriptions).toBe(scenario.lifetime ?? '^ 149ms !')
      expectSubscriptions(stop$.subscriptions).toBe(scenario.position ? '^ 149ms !' : [])
    })
  })
}

// 4. The Whispering Game. Compare each handoff with the written story.
test('four local edits produce the same story as one composed operator', () => {
  const ordered = mishearRolls(original)
  const hired = repairOrder(ordered)
  const fired = mishearHired(hired)
  const looking = retell(fired)
  assert.deepEqual([ordered, hired, fired, looking], [
    'The baker ordered twelve trolls.',
    'The baker hired twelve trolls.',
    'The baker fired twelve trolls.',
    'Twelve unemployed trolls are looking for work.',
  ])
  const received = []
  of(original).pipe(passItOn).subscribe(story => received.push(story))
  assert.deepEqual(received, [looking])
})

test('the final participant speaks before the starter reveals the original', () => {
  const spoken = []
  const sub = play((speaker, story) => spoken.push([speaker, story]))
  assert.deepEqual(spoken, [
    ['Final participant', 'We have an unemployment problem in the troll community!'],
    ['Starter', 'The baker ordered twelve rolls.'],
  ])
  assert.equal(sub.closed, true)
})

test('repeating a story unchanged and withholding it give different traces', () => {
  const listen = rule => {
    const trace = []
    of('Trolls!', 'Rolls!').pipe(rule).subscribe({
      next: story => trace.push(story),
      complete: () => trace.push('complete'),
    })
    return trace
  }
  assert.deepEqual(listen(map(story => story)), ['Trolls!', 'Rolls!', 'complete'])
  assert.deepEqual(listen(filter(story => story !== 'Trolls!')), ['Rolls!', 'complete'])
})

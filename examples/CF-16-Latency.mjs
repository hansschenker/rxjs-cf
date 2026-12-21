// CF-16 · Run from the repository root with Node.js 22+ and RxJS 7.8.2
// npm ci
// node examples/CF-16-Latency.mjs
//
// One virtual millisecond per frame. A arrives at 0, B at 50.
// Measure from input to admission, from admission to response, and
// across the lifetimes of the two inner subscriptions.
import { concatMap, defer, exhaustMap, finalize, map, mergeMap, switchMap, tap, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { deepStrictEqual } from 'node:assert/strict'

const run = (policy, flatten) => {
  const clock = new TestScheduler(deepStrictEqual)
  const durations = { A: 200, B: 20 }
  const records = Object.keys(durations).map(id => ({
    policy, id, input: null, start: null, response: null, end: null,
  }))
  const recordFor = id => records.find(row => row.id === id)

  clock.run(({ cold }) => {
    const request = id => defer(() => {
      const row = recordFor(id)
      row.start = clock.now()
      return timer(durations[id], clock).pipe(
        map(() => id),
        finalize(() => { row.end = clock.now() }),
      )
    })

    // The triggers are identical across runs. Each policy decides which
    // requests to admit and the moment each subscription starts.
    const input$ = cold('a 49ms b|', { a: 'A', b: 'B' })
    input$.pipe(
      tap(id => { recordFor(id).input = clock.now() }),
      flatten(request),
    ).subscribe(id => {
      recordFor(id).response = clock.now()
    })
  })

  const [a, b] = records
  const overlap = b.start === null ? 0
    : Math.max(0, Math.min(a.end, b.end) - Math.max(a.start, b.start))
  return records.map(row => ({
    ...row,
    queued: row.start === null ? null : row.start - row.input,
    latency: row.response === null ? null : row.response - row.start,
    total: row.response === null ? null : row.response - row.input,
    overlap,
  }))
}

const policies = { mergeMap, concatMap, switchMap, exhaustMap }
const results = Object.entries(policies).flatMap(([name, flatten]) => run(name, flatten))

console.log('All times in virtual ms. A null start means ignored. A start without a response means cancelled here.')
console.log('Latency runs from request start to response. Total starts at input. Overlap applies to the pair.')
console.table(results)

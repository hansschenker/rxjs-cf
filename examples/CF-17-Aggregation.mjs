// CF-17 · Node.js 22+, RxJS 7.8.2
// Run from the repository root with node examples/CF-17-Aggregation.mjs
import { deepStrictEqual } from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { count, max, min, reduce, scan, takeUntil, tap, toArray } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { sum } from './CF-17.mjs'

// Each row has private state. All rows listen to the same two live sources.
// The probe always sits immediately before the accumulator.
export const runAggregation = () => {
  const clock = new TestScheduler(deepStrictEqual)
  const reports = []
  clock.run(({ hot }) => {
    const readings$ = hot('10ms a 9ms b 9ms c 19ms d', { a: 4, b: 2, c: 7, d: 5 })
    const stop$ = hot('40ms s')
    const operations = {
      reduce: reduce(sum, 0), count: count(), min: min(), max: max(),
      toArray: toArray(), scan: scan(sum, 0),
    }

    for (const [name, aggregate] of Object.entries(operations)) {
      for (const position of ['before', 'after']) {
        const row = { name, position, readings: [], inputEnd: null, deliveries: [], complete: null }
        reports.push(row)
        const probe = tap({
          next: value => row.readings.push([clock.now(), value]),
          complete: () => { row.inputEnd = [clock.now(), 'complete'] },
          unsubscribe: () => { row.inputEnd = [clock.now(), 'cancelled'] },
        })
        const result$ = position === 'before'
          ? readings$.pipe(takeUntil(stop$), probe, aggregate)
          : readings$.pipe(probe, aggregate, takeUntil(stop$))

        result$.subscribe({
          next: value => row.deliveries.push([clock.now(), value]),
          complete: () => { row.complete = clock.now() },
        })
      }
    }
  })
  return reports
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const format = ([time, value]) => `${JSON.stringify(value)} at ${time}`
  console.log('Live readings 4, 2, 7, 5 at 10, 20, 30, 50 ms. Stop at 40 ms.')
  console.log('Move takeUntil before or after each operator. All times in virtual ms.')
  console.table(runAggregation().map(row => ({
    operator: row.name,
    takeUntil: row.position,
    inputEnd: row.inputEnd[1] + ' at ' + row.inputEnd[0],
    deliveries: row.deliveries.map(format).join(', ') || 'no value',
    displayComplete: row.complete,
  })))
}

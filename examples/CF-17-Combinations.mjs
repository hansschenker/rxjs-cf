// CF-17 · Node.js 22+, RxJS 7.8.2
// Run from the repository root with node examples/CF-17-Combinations.mjs
import { deepStrictEqual } from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import {
  combineLatest, concat, forkJoin, merge, race, sequenceEqual, tap, withLatestFrom, zip,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

const combinations = {
  race: (a, b) => race(a, b),
  withLatestFrom: (a, b) => a.pipe(withLatestFrom(b)),
  zip: (a, b) => zip(a, b),
  sequenceEqual: (a, b) => a.pipe(sequenceEqual(b)),
  merge: (a, b) => merge(a, b),
  concat: (a, b) => concat(a, b),
  combineLatest: (a, b) => combineLatest([a, b]),
  forkJoin: (a, b) => forkJoin([a, b]),
}

// Each combination has its own two connections to the same live sources.
// A completed input and a cancelled subscription leave different records.
export const runCombinations = () => {
  const clock = new TestScheduler(deepStrictEqual)
  const reports = {}
  clock.run(({ hot }) => {
    const a = hot('10ms a 9ms |')
    const b = hot('30ms b 9ms c 9ms |', { b: 1, c: 2 })

    for (const [name, combine] of Object.entries(combinations)) {
      const inputs = {}
      const trace = (source, id) => source.pipe(tap({
        subscribe: () => { inputs[id] = { start: clock.now() } },
        complete: () => { inputs[id].complete = clock.now() },
        unsubscribe: () => { inputs[id].cancel = clock.now() },
      }))

      const report = { inputs, deliveries: [], complete: null }
      reports[name] = report
      combine(trace(a, 'A'), trace(b, 'B')).subscribe({
        next: value => report.deliveries.push([clock.now(), value]),
        complete: () => { report.complete = clock.now() },
      })
    }
  })
  return reports
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const interval = ({ start, complete, cancel }) =>
    complete == null ? `${start}–${cancel} cancelled` : `${start}–${complete} complete`
  const format = ([time, value]) => `${time} ms → ${JSON.stringify(value)}`

  console.log('Two live sources on one virtual clock. All times in ms.')
  console.log('A emits "a" at 10 and completes at 20. B emits 1 at 30 and 2 at 40, then completes at 50.')
  console.table(Object.entries(runCombinations()).map(([operator, report]) => ({
    operator,
    A: interval(report.inputs.A),
    B: interval(report.inputs.B),
    deliveries: report.deliveries.map(format).join(', ') || 'none',
    complete: report.complete,
  })))
}

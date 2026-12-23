// CF-17 · Node.js 22+, RxJS 7.8.2
// Run from the repository root with node examples/CF-17.mjs
import { deepStrictEqual } from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import {
  asyncScheduler, bufferCount, filter, map, observeOn, range, reduce, scan, take, tap,
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

export const sum = (total, value) => total + value

// One fresh, private range per run. Count at the source and record the
// end of that connection separately from completion at the display.
export const measure = (...operators) => {
  const report = { produced: 0, sourceEnd: null, firstDelivery: null, values: [], completed: false }
  const clock = new TestScheduler(deepStrictEqual)
  clock.run(() => {
    let returned = false
    range(1, 100).pipe(
      tap({
        next: () => { report.produced++ },
        complete: () => { report.sourceEnd = 'complete' },
        unsubscribe: () => { report.sourceEnd = 'cancelled' },
      }),
      ...operators,
    ).subscribe({
      next: value => {
        // Zero-delay work can share a virtual timestamp with inline work.
        if (report.values.length === 0) report.firstDelivery = returned ? 'later' : 'inline'
        report.values.push(value)
      },
      complete: () => { report.completed = true },
    })
    returned = true
  })
  // run() drains the virtual clock, including queued asyncScheduler deliveries.
  return report
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const double = value => value * 2
  const divisibleBy5 = value => value % 5 === 0
  const later = observeOn(asyncScheduler)
  const workflows = [
    ['map(double) → take(1)', map(double), take(1)],
    ['filter(divisibleBy5) → take(1)', filter(divisibleBy5), take(1)],
    ['scan(sum, 0) → take(1)', scan(sum, 0), take(1)],
    ['bufferCount(3) → take(1)', bufferCount(3), take(1)],
    ['reduce(sum, 0) → take(1)', reduce(sum, 0), take(1)],
    ['take(3) → reduce(sum, 0)', take(3), reduce(sum, 0)],
    ['scan(sum, 0) → later → take(1)', scan(sum, 0), later, take(1)],
    ['scan(sum, 0) → take(1) → later', scan(sum, 0), take(1), later],
  ]

  console.log('Private range(1, 100) · later = observeOn(asyncScheduler) in virtual time')
  console.table(workflows.map(([workflow, ...operators]) => {
    const { produced, sourceEnd, firstDelivery, values, completed } = measure(...operators)
    return { workflow, produced, sourceEnd, firstDelivery, deliveries: JSON.stringify(values), completed }
  }))
}

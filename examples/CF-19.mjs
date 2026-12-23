// CF-19 · Run with node examples/CF-19.mjs on Node.js 22+ and RxJS 7.8.2.
import { deepStrictEqual } from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { Subject, concatMap, finalize, reduce, takeUntil, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { sum } from './CF-17.mjs'

export const totalUntil = control$ => values$ =>
  values$.pipe(takeUntil(control$), reduce(sum, 0))

export const runSignals = () => {
  const clock = new TestScheduler(deepStrictEqual)
  const rows = []
  clock.run(({ cold }) => {
    const measure = (action, act) => {
      const row = { action, readings: [], readerEnd: null, controlEnd: null, output: [] }
      const control$ = new Subject()
      const stop$ = control$.pipe(finalize(() => { row.controlEnd = clock.now() }))
      const values$ = cold('10ms a 9ms b 9ms c 9ms |', { a: 2, b: 3, c: 7 }).pipe(tap({
        next: value => row.readings.push([clock.now(), value]),
        complete: () => { row.readerEnd = [clock.now(), 'complete'] },
        unsubscribe: () => { row.readerEnd = [clock.now(), 'cancel'] },
      }))
      const subscription = values$.pipe(totalUntil(stop$)).subscribe({
        next: value => row.output.push([clock.now(), 'next', value]),
        complete: () => row.output.push([clock.now(), 'complete']),
        error: err => row.output.push([clock.now(), 'error', err.message]),
      })
      clock.schedule(() => act(control$, subscription), 25)
      rows.push(row)
    }
    measure('control$.next(false)', control$ => control$.next(false))
    measure('control$.complete()', control$ => control$.complete())
    measure('control$.error(err)', control$ => control$.error(new Error('control failed')))
    measure('subscription.unsubscribe()', (_, subscription) => subscription.unsubscribe())
  })
  return rows
}

// The reader can finish sending crate IDs while an inspection is still running.
// Record projection separately so we can see exactly when B leaves the queue.
export const runInspections = ({ first = '10ms x 9ms |', cancelAt } = {}) => {
  const clock = new TestScheduler(deepStrictEqual)
  const trace = []
  const record = (connection, event) => trace.push({ ms: clock.now(), connection, event })
  const observe = name => tap({
    subscribe: () => record(name, 'subscribe'),
    next: value => record(name, `next(${value})`),
    complete: () => record(name, 'complete'),
    error: () => record(name, 'error'),
    unsubscribe: () => record(name, 'unsubscribe'),
  })

  clock.run(({ cold }) => {
    const crates$ = cold('a 4ms b 2ms |', { a: 'A', b: 'B' })
    const inspect = id => {
      record('concatMap', `project(${id})`)
      const counts$ = id === 'A'
        ? cold(first, { x: 2 }, new Error('Inspection failed'))
        : cold('5ms y 4ms |', { y: 3 })
      return counts$.pipe(observe('Branch ' + id))
    }
    const display = crates$.pipe(
      observe('Reader'),
      concatMap(inspect),
      observe('Display'),
    ).subscribe({ error: () => { /* The display tap recorded the failure. */ } })
    if (cancelAt !== undefined) clock.schedule(() => display.unsubscribe(), cancelAt)
  })
  return trace
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const format = ([time, event, value]) =>
    (value === undefined ? event : event + '(' + value + ')') + ' at ' + time + ' ms'
  console.log('Each reader connects at 0 ms. Crates hold 2, 3 and 7 apples at 10, 20 and 30 ms.')
  console.table(runSignals().map(row => ({
    actionAt25ms: row.action,
    readings: row.readings.map(([, value]) => value).join(', '),
    readerEnd: format(row.readerEnd),
    controlDetached: row.controlEnd + ' ms',
    output: row.output.map(format).join(', ') || 'silent',
  })))
  console.log('Two inspections with concatMap. Which event lets B start?')
  console.table(runInspections())
}

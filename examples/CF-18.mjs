// CF-18 · Run with node examples/CF-18.mjs on Node.js 22+ and RxJS 7.8.2.
import { deepStrictEqual } from 'node:assert/strict'
import { fileURLToPath } from 'node:url'
import { scan, startWith, take, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { sum } from './CF-17.mjs'

// Both displays use the same transition. Only the second announces zero.
export const updates = scan(sum, 0)
export const initialAndUpdates = source$ => source$.pipe(updates, startWith(0))

export const runDisplays = () => {
  const clock = new TestScheduler(deepStrictEqual)
  const rows = []
  clock.run(({ cold }) => {
    const measure = (policy, ...operators) => {
      // Give every display its own reader. Observe the connection upstream
      // and the signals downstream, including the case where no reader starts.
      const row = { policy, connected: null, readerEnd: null, values: [], complete: null }
      const reader$ = cold('10ms a 9ms b 9ms |', { a: 2, b: 3 }).pipe(tap({
        subscribe: () => { row.connected = clock.now() },
        complete: () => { row.readerEnd = ['complete', clock.now()] },
        unsubscribe: () => { row.readerEnd = ['cancel', clock.now()] },
      }))
      reader$.pipe(...operators).subscribe({
        next: value => row.values.push([clock.now(), value]),
        complete: () => { row.complete = clock.now() },
      })
      rows.push(row)
    }
    measure('Updates', updates)
    measure('Initial and updates', initialAndUpdates)
    measure('First update', updates, take(1))
    measure('First reading', initialAndUpdates, take(1))
  })
  return rows
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  console.log('Crates of 2 and 3 apples at 10 and 20 ms. All displays connect at 0 ms.')
  console.table(runDisplays().map(row => ({
    policy: row.policy,
    readerStarts: row.connected === null ? 'never' : row.connected + ' ms',
    readerEnds: row.readerEnd ? row.readerEnd.join(' at ') + ' ms' : '—',
    displayValues: row.values.map(([time, value]) => value + ' at ' + time + ' ms').join(', '),
    displayCompletes: row.complete + ' ms',
  })))
}

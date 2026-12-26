// CF-27 · Run with npm run demo:cf27. All times are virtual milliseconds.
import { filter, map, scan, share, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  add, atLeast, createPrivateTotals, createSharedTotal, weightOf, type Apple
} from './CF-27.mjs'

const sequence = '100ms A 99ms B 99ms C 99ms D 49ms |'
const apples: Record<string, Apple> = {
  A: { id: 'A', grams: 150 },
  B: { id: 'B', grams: 90 },
  C: { id: 'C', grams: 180 },
  D: { id: 'D', grams: 140 }
}

console.log('1 · Follow one connection. How far does B travel?')
const clock = new TestScheduler(() => {})
clock.run(({ cold }) => {
  const log = (event: string) => console.log(clock.now(), 'ms ·', event)
  // The taps observe the same execution without adding connections.
  const total$ = cold<Apple>(sequence, apples).pipe(
    tap(apple => log('scale ' + apple.id)),
    map(weightOf),
    tap(grams => log('map ' + grams)),
    filter(atLeast(140)),
    tap(grams => log('filter ' + grams)),
    scan(add, 0),
    tap(total => log('scan ' + total)),
    share()
  )
  total$.subscribe({
    next: total => log('display ' + total),
    complete: () => log('complete')
  })
})

for (const [title, createTotals] of [
  ['2 · Share after scan', createSharedTotal],
  ['3 · Share before scan', createPrivateTotals]
] as const) {
  console.log('\n' + title + ' · What will Hall see first?')
  const time = new TestScheduler(() => {})
  time.run(({ cold, flush }) => {
    const log = (event: string) => console.log(time.now(), 'ms ·', event)
    const scale$ = cold<Apple>(sequence, apples)
    const total$ = createTotals(scale$)
    const display = (name: string) => {
      log(name + ' connects')
      return total$.subscribe({
        next: total => log(name + ' ' + total),
        complete: () => log(name + ' complete')
      })
    }

    const desk = display('Desk')
    time.schedule(() => display('Hall'), 250)
    time.schedule(() => {
      desk.unsubscribe()
      log('Desk disconnects')
    }, 350)
    flush()
    console.log('Scale connections', scale$.subscriptions.length)
  })
}

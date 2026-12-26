// CF-29 · npm run demo:cf29
import { take } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { createAppleConveyor } from './CF-29.conveyor.mjs'
import {
  bind, orders, pure, readLabel, readWithGenerator, runHandoff, shareLabels
} from './CF-29.mjs'

const label = bind(pure<string, string>('A'), id => pure<string, string>('ticket ' + id))
console.log('Same computation, two final continuations')
console.log(label(text => 'Desk receives ' + text))
console.log(label(text => 'Hall receives ' + text))

for (const order of orders) {
  console.log('\nRequest order · ' + order.join(' then '))
  for (const reader of [readLabel, readWithGenerator]) {
    const { Desk, Hall } = await runHandoff(order, reader)
    console.log(reader.name + ' · Desk ' + Desk + ' · Hall ' + Hall)
  }

  const clock = new TestScheduler(() => {})
  clock.run(({ cold, flush }) => {
    const tickets$ = cold<string>('10ms A 9ms |')
    const labels$ = shareLabels(tickets$)
    for (const name of order) {
      const log = (event: string) => console.log(clock.now() + ' ms · ' + name + ' · ' + event)
      labels$.subscribe({ next: log, complete: () => log('complete') })
    }
    flush()
    console.log('RxJS reader connections', tickets$.subscriptions.length)
  })
}

console.log('\nApple Conveyor · composition')
const labels$ = createAppleConveyor([100, 150, 200], console.log)
const display = {
  next: (label: string) => console.log('display ' + label),
  complete: () => console.log('complete')
}
console.log('\nConnect the display · activation and synchronous execution')
labels$.subscribe(display)

console.log('\nConnect again with take(1) · does the scale reach 200?')
labels$.pipe(take(1)).subscribe(display)

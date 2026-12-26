// CF-29 · npm run demo:cf29
import { TestScheduler } from 'rxjs/testing'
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

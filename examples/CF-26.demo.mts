// CF-26 · Run all three experiments with npm run demo:cf26.
import { defer, map, of, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { paceReads, queueTickets, shareReceipts, shareTickets } from './CF-26.mjs'

const printer = (log: (event: string) => void) => (ticket: string) =>
  defer(() => {
    log('start ' + ticket)
    return timer(1000).pipe(map(() => ticket))
  })

for (const [title, run] of [['1. Queue', queueTickets], ['2. Pace', paceReads]] as const) {
  console.log(title + ' · When does the printer read C?')
  const clock = new TestScheduler(() => {})
  clock.run(() => {
    const log = (event: string) => console.log(clock.now() + ' ms', event)
    const tickets = ['A', 'B', 'C']
    const readOne = () => {
      const ticket = tickets.shift()
      if (ticket === undefined) throw new Error('No more tickets')
      log('read  ' + ticket)
      return of(ticket)
    }
    run(readOne, printer(log)).subscribe(ticket => log('done  ' + ticket))
  })
  console.log()
}

console.log('3. Share · One ticket, two displays. How many prints?')
for (const run of [shareTickets, shareReceipts]) {
  console.log(run.name)
  const clock = new TestScheduler(() => {})
  clock.run(({ cold }) => {
    const log = (event: string) => console.log(clock.now() + ' ms', event)
    const receipts$ = run(cold<string>('10ms A|'), printer(log))
    receipts$.subscribe(ticket => log('desk  ' + ticket))
    receipts$.subscribe(ticket => log('hall  ' + ticket))
  })
}

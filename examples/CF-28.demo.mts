// CF-28 · Run with npm run demo:cf28. All times are virtual milliseconds.
import { concat, of, share, take, tap, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import {
  delayThenTake, finishAfterFirst, mapAfterConcat, mapEachBatch, selectFirst, takeThenDelay
} from './CF-28.mjs'

const observe = (name: string, run: (tickets$: Observable<string>) => Observable<string>) => {
  const clock = new TestScheduler(() => {})
  const log = (event: string) => console.log(clock.now() + ' ms', event)
  console.log('\n' + name)
  clock.run(({ cold }) => {
    const reader$ = cold<string>('10ms A 9ms B').pipe(
      tap({ next: id => log('read ' + id), finalize: () => log('reader disconnected') })
    )
    const display = run(reader$).subscribe({
      next: value => log('display ' + value),
      complete: () => log('display complete')
    })
    clock.schedule(() => {
      if (display.closed) return
      log('close display')
      display.unsubscribe()
    }, 40)
  })
}

console.log('1 · Will the next batch start?')
for (const select of [finishAfterFirst, selectFirst]) {
  observe(select.name, tickets$ => concat(select(tickets$), of('Z')))
}

console.log('\n2 · Which tickets does the reader process?')
for (const schedule of [takeThenDelay, delayThenTake]) observe(schedule.name, schedule)

console.log('\n3 · A second display joins at 15 ms')
for (const schedule of [takeThenDelay, delayThenTake]) {
  const clock = new TestScheduler(() => {})
  const log = (event: string) => console.log(clock.now() + ' ms', event)
  console.log('\n' + schedule.name)
  clock.run(({ cold }) => {
    const shared$ = cold<string>('10ms A 9ms B').pipe(
      tap({
        subscribe: () => log('reader connected'),
        finalize: () => log('reader disconnected')
      }),
      share()
    )
    schedule(shared$).subscribe(id => log('desk ' + id))
    clock.schedule(() => {
      log('hall connects')
      shared$.pipe(take(1)).subscribe(id => log('hall ' + id))
    }, 15)
  })
}

console.log('\n4 · Where does the index start again?')
const label = (id: string) => 'Ticket ' + id
const indexedLabel = (id: string, index: number) => id + index

for (const [name, project] of [['Value only', label], ['With index', indexedLabel]] as const) {
  console.log(name)
  for (const combine of [mapAfterConcat, mapEachBatch]) {
    const results: string[] = []
    combine(of('A'), of('B'), project).subscribe(value => results.push(value))
    console.log(combine.name, results)
  }
}

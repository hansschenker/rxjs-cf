// CF-25 · Run all three experiments with npm run demo:cf25.
import { from, type Observable } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { drive, follow, monitor, type Action } from './CF-25.mjs'

const clock = new TestScheduler(() => {})
const trace = <T,>(label: string, sequence$: Observable<T>) =>
  sequence$.subscribe(value => console.log(clock.now() + ' ms', label, value))

console.log('1. Redirect · Aim for 100, then ask for 20 while the display shows 40.')
clock.run(({ cold }) => {
  const targets$ = cold('a 449ms b|', { a: 100, b: 20 })
  const elapsedMs$ = cold('400ms a 629ms b', { a: 400, b: 1030 })
  trace('previous target', follow(targets$, elapsedMs$, 1000, 'target'))
  trace('last display   ', follow(targets$, elapsedMs$, 1000))
})

console.log('\n2. Coast · Release the accelerator halfway between two observations.')
const actions: Action[] = [
  { at: 0, acceleration: 4 },
  { at: 500, acceleration: 0 },
  { at: 1000 }
]
drive(from(actions)).subscribe(({ at, x, v }) => {
  console.log(at + ' ms', x + ' m', v + ' m/s')
})

console.log('\n3. Monitor · Which messages reach each view?')
const displayClock = new TestScheduler(() => {})
displayClock.run(({ cold }) => {
  const samples$ = cold('A 29ms B 29ms C 29ms D 29ms E|')
  const { icon$, gauge$ } = monitor(samples$, 100)
  icon$.subscribe(value => console.log(displayClock.now() + ' ms', 'icon ', value))
  gauge$.subscribe(value => console.log(displayClock.now() + ' ms', 'gauge', value))
})

// From the repository root, run node examples/CF-15.mjs
import { pathToFileURL } from 'node:url'
import {
  asyncScheduler, concatMap, delay, finalize, of, scan, share, startWith, take, tap
} from 'rxjs'

export const apples$ = of('A', 'B', 'C', 'D')
export const wash = apple => of(apple).pipe(delay(1000))

// One wash at a time. The projection runs when the station has room.
export const createStation = (input$ = apples$, washApple = wash) =>
  input$.pipe(concatMap(washApple))

export const countApples = scan(count => count + 1, 0)

// Build this Observable once. Each display subscribes to the same description.
export const createDisplay = station$ => station$.pipe(
  share(),
  countApples,
  startWith(0),
  take(3) // Initial zero and two readings
)

// Only the command-line demo connects the displays. Imports stay idle.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const start = asyncScheduler.now()
  const log = message => console.log(`${asyncScheduler.now() - start} ms  ${message}`)

  const station$ = createStation(apples$, apple => {
    log(`Start washing ${apple}`)
    return wash(apple)
  }).pipe(
    tap(apple => log(`Washed ${apple}`)),
    finalize(() => log('Station disconnected'))
  )

  const display$ = createDisplay(station$)
  const connect = name => display$.subscribe({
    next: count => log(`Display ${name} shows ${count}`),
    complete: () => log(`Display ${name} completes`)
  })

  connect('A')
  asyncScheduler.schedule(() => connect('B'), 1500)
}

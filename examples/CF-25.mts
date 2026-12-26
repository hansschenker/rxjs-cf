import {
  map, scan, share, shareReplay, startWith, switchMap, takeWhile,
  throttleTime, type Observable
} from 'rxjs'

// A new connection measures milliseconds from its own start.
// Supply a fresh sequence per subscription, e.g. animationFrames().pipe(map(f => f.elapsed)).
export function progress(elapsedMs$: Observable<number>, durationMs: number) {
  if (!Number.isFinite(durationMs) || durationMs <= 0) {
    throw new RangeError('Duration must be positive and finite')
  }
  return elapsedMs$.pipe(
    map(ms => Math.min(1, ms / durationMs)),
    takeWhile(fraction => fraction < 1, true)
  )
}

type Slide = Readonly<{ from: number, to: number, x: number }>
type Change = (slide: Slide) => Slide
type Origin = 'display' | 'target'

const aim = (to: number, origin: Origin): Change => slide => {
  const from = origin === 'display' ? slide.x : slide.to
  return { from, to, x: from }
}

const move = (fraction: number): Change => ({ from, to }) => ({
  from, to, x: fraction === 1 ? to : from + (to - from) * fraction
})

export function follow(
  targets$: Observable<number>, elapsedMs$: Observable<number>,
  durationMs: number, origin: Origin = 'display'
) {
  const fraction$ = progress(elapsedMs$, durationMs)
  const changesFor = (to: number) => fraction$.pipe(
    map(move),
    startWith(aim(to, origin))
  )

  // Each Branch owns its clock. The connection outside the Branch owns the position.
  const initial: Slide = { from: 0, to: 0, x: 0 }
  return targets$.pipe(
    switchMap(changesFor),
    scan((slide, change) => change(slide), initial),
    map(slide => slide.x)
  )
}

// One monotonic clock in milliseconds. Positions in m, velocity in m/s,
// acceleration in m/s². A sample without a new command keeps the old setting.
export type Action = Readonly<{ at: number, acceleration?: number }>
export type Vehicle = Readonly<{ at: number, x: number, v: number, acceleration: number }>
const rest: Vehicle = { at: 0, x: 0, v: 0, acceleration: 0 }

export function advance(state: Vehicle, action: Action): Vehicle {
  const seconds = (action.at - state.at) / 1000
  if (!Number.isFinite(seconds) || seconds < 0) {
    throw new RangeError('Action times must be finite and nondecreasing')
  }
  const { x, v, acceleration } = state
  return {
    at: action.at,
    x: x + v * seconds + acceleration * seconds ** 2 / 2,
    v: v + acceleration * seconds,
    acceleration: action.acceleration ?? acceleration
  }
}

export function drive(actions$: Observable<Action>) {
  return actions$.pipe(
    scan(advance, rest),
    shareReplay({ bufferSize: 1, refCount: true })
  )
}

// An incoming telemetry feed. No history is replayed to a new view here.
export function monitor<T>(samples$: Observable<T>, gaugeMs: number) {
  const icon$ = samples$.pipe(share())
  const gauge$ = icon$.pipe(throttleTime(gaugeMs))
  return { icon$, gauge$ }
}

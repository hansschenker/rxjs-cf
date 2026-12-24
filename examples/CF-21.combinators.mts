// The examples and generated histories exercise exactly the same two operators.
import {
  map, shareReplay, startWith, withLatestFrom,
  type MonoTypeOperatorFunction, type Observable, type OperatorFunction
} from 'rxjs'

export const snapshot = <V,>(value$: Observable<V>): OperatorFunction<unknown, V> =>
  trigger$ => trigger$.pipe(
    withLatestFrom(value$),
    map(([, value]) => value)
  )

export const hold = <V,>(initial: V): MonoTypeOperatorFunction<V> =>
  events$ => events$.pipe(
    startWith(initial),
    shareReplay({ bufferSize: 1, refCount: true })
  )

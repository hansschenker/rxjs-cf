import { concatMap, takeUntil, type Observable } from 'rxjs'
import type { UntilScope } from './lifetime.js'

/** One queue per subscriber. Sources provide the clock and the work. */
export const queueUntil = <Input, Output>(
  scope: UntilScope,
  input$: Observable<Input>,
  stop$: Observable<unknown>,
  start: (input: Input) => Observable<Output>
): Observable<Output> =>
  scope === 'input'
    ? input$.pipe(takeUntil(stop$), concatMap(start))
    : input$.pipe(concatMap(start), takeUntil(stop$))

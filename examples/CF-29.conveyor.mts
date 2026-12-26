// CF-29 · Follow the same line through composition, activation and execution.
import { defer, filter, map, of, type OperatorFunction } from 'rxjs'

export const acceptWeight = (grams: number) => grams >= 150
export const labelWeight = (grams: number) => grams + ' g'

type RecordEvent = (event: string) => void

// Applying an operator builds a description. defer records when the receiver
// connects to that description, without creating a separate subscription.
const traceOperator = <A, B>(
  name: string,
  operator: OperatorFunction<A, B>,
  record: RecordEvent
): OperatorFunction<A, B> => source$ => {
  record('compose ' + name)
  const result$ = operator(source$)
  return defer(() => {
    record('subscribe ' + name)
    return result$
  })
}

export const createAppleConveyor = (
  weights: readonly number[],
  record: RecordEvent,
  notation: 'pipe' | 'nested' = 'pipe'
) => {
  const scale$ = defer(() => {
    record('subscribe scale')
    return of(...weights)
  })

  const inspect = traceOperator('filter', filter((grams: number) => {
    record('inspect ' + grams)
    return acceptWeight(grams)
  }), record)

  const label = traceOperator('map', map((grams: number) => {
    record('label ' + grams)
    return labelWeight(grams)
  }), record)

  return notation === 'pipe'
    ? scale$.pipe(inspect, label)
    : label(inspect(scale$))
}

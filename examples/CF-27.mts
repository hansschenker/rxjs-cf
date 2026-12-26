import { filter, map, pipe, scan, share, type Observable } from 'rxjs'

export type Apple = Readonly<{ id: string, grams: number }>

export const weightOf = (apple: Apple) => apple.grams
export const atLeast = (minimum: number) => (grams: number) => grams >= minimum
export const add = (total: number, grams: number) => total + grams

// Two operators compose into one operator that both workflows can reuse.
export const acceptedWeights = pipe(map(weightOf), filter(atLeast(140)))

// One running total for all connected displays. A new display waits for the next update.
export const createSharedTotal = (apples$: Observable<Apple>) =>
  apples$.pipe(acceptedWeights, scan(add, 0), share())

// One sequence of accepted weights. Each display starts its own total at zero.
export const createPrivateTotals = (apples$: Observable<Apple>) =>
  apples$.pipe(acceptedWeights, share(), scan(add, 0))

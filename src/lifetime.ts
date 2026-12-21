/** A single serial queue after activation. IDs identify occurrences, never payloads.
 * Waiting IDs have no inner subscription. Events are already in delivery order.
 */
export type UntilScope = 'input' | 'workflow'
export type Lifetime =
  | Readonly<{ phase: 'accepting' | 'draining', work: readonly string[] }>
  | Readonly<{ phase: 'closed', reason: 'complete' | 'error' | 'cancel' }>

export type LifetimeEvent =
  | Readonly<{ kind: 'admit' | 'innerComplete', id: string }>
  | Readonly<{ kind: 'inputComplete' | 'stop' | 'error' | 'cancel' }>

export const beginLifetime = (): Lifetime => ({ phase: 'accepting', work: [] })

/** Only the head has an active inner observation. */
export const activeId = (state: Lifetime): string | undefined =>
  state.phase === 'closed' ? undefined : state.work[0]

const complete = (): Lifetime => ({ phase: 'closed', reason: 'complete' })

/** One logical step per delivered event. Time, values and resources stay outside this model. */
export const advanceLifetime = (
  scope: UntilScope, state: Lifetime, event: LifetimeEvent
): Lifetime => {
  if (state.phase === 'closed') return state
  switch (event.kind) {
    case 'admit':
      return state.phase === 'accepting'
        ? { phase: 'accepting', work: [...state.work, event.id] }
        : state
    case 'innerComplete': {
      if (activeId(state) !== event.id) return state
      const work = state.work.slice(1)
      return state.phase === 'draining' && work.length === 0
        ? complete()
        : { phase: state.phase, work }
    }
    case 'stop':
      if (scope === 'workflow') return complete()
      return endInput(state)
    case 'inputComplete':
      return endInput(state)
    case 'error':
    case 'cancel':
      return { phase: 'closed', reason: event.kind }
  }
}

const endInput = (state: Exclude<Lifetime, { phase: 'closed' }>): Lifetime =>
  state.work.length === 0 ? complete() : { phase: 'draining', work: state.work }

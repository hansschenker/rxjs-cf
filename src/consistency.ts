/** CF-01 bounded, single-session latest-only specification. No effects or RxJS dependency. */
export type Role = 'a' | 'b';
export type Tagged<T> = Readonly<{ revision: number; value: T }>;
export type Event<T> =
  | Readonly<{ kind: 'begin'; revision: number }>
  | Readonly<{ kind: 'result'; role: Role; revision: number; value: T }>
  | Readonly<{ kind: 'failure'; role: Role; revision: number; error: string }>
  | Readonly<{ kind: 'outer-complete' }>
  | Readonly<{ kind: 'outer-error'; error: string }>
  | Readonly<{ kind: 'cancel' }>;
export type State<T> = Readonly<{
  status: 'active' | 'complete' | 'error' | 'cancelled';
  outerClosed: boolean;
  revision: number | null;
  a: Tagged<T> | null;
  b: Tagged<T> | null;
  published: boolean;
}>;
export type Action<T> =
  | Readonly<{ kind: 'next'; revision: number; a: Tagged<T>; b: Tagged<T> }>
  | Readonly<{ kind: 'complete' }>
  | Readonly<{ kind: 'error'; error: string }>;
export type Transition<T> = Readonly<{ state: State<T>; actions: readonly Action<T>[] }>;
export const initial = <T>(): State<T> => ({status: 'active', outerClosed: false, revision: null, a: null, b: null, published: false});
const noAction = <T>(state: State<T>): Transition<T> => ({state, actions: []});
const complete = <T>(state: State<T>): Transition<T> => ({state: {...state, status: 'complete', outerClosed: true}, actions: [{kind: 'complete'}]});
const fail = <T>(state: State<T>, error: string): Transition<T> => ({state: {...state, status: 'error', outerClosed: true}, actions: [{kind: 'error', error}]});
export const step = <T>(state: State<T>, event: Event<T>): Transition<T> => {
  if (state.status !== 'active') return noAction(state);
  switch (event.kind) {
    case 'cancel': return noAction({...state, status: 'cancelled', outerClosed: true});
    case 'outer-error': return state.outerClosed ? noAction(state) : fail(state, event.error);
    case 'outer-complete': {
      if (state.outerClosed) return noAction(state);
      return state.revision === null || state.published ? complete(state) : noAction({...state, outerClosed: true});
    }
    case 'begin': {
      if (state.outerClosed) return noAction(state);
      if (!Number.isSafeInteger(event.revision) || event.revision < 0 || (state.revision !== null && event.revision <= state.revision)) {
        throw new RangeError('Invalid revision: expected strictly increasing nonnegative safe integer');
      }
      return noAction({...state, revision: event.revision, a: null, b: null, published: false});
    }
    case 'failure':
      return state.revision !== event.revision || state[event.role] !== null ? noAction(state) : fail(state, event.error);
    case 'result': {
      if (state.revision !== event.revision || state[event.role] !== null) return noAction(state);
      const updated: State<T> = {...state, [event.role]: {revision: event.revision, value: event.value}};
      if (updated.a === null || updated.b === null) return noAction(updated);
      const next: Action<T> = {kind: 'next', revision: event.revision, a: updated.a, b: updated.b};
      const published: State<T> = {...updated, published: true};
      if (published.outerClosed) return {state: {...published, status: 'complete'}, actions: [next, {kind: 'complete'}]};
      return {state: published, actions: [next]};
    }
  }
};

// CF-25 · Run with npm run test:cf25. All times are virtual milliseconds.
import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { array, integer, property, assert as check } from 'fast-check'
import { last, of, share, throttleTime } from 'rxjs'
import { TestScheduler, type RunHelpers } from 'rxjs/testing'
import { advance, drive, follow, monitor, progress, type Action, type Vehicle } from './CF-25.mjs'

const clock = () => new TestScheduler(assert.deepEqual)

// Each Branch has its own elapsed clock. Its second frame misses the deadline by 30 ms.
const frames = (cold: RunHelpers['cold']) => cold<number>('400ms f 629ms g', { f: 400, g: 1030 })
const targets = (cold: RunHelpers['cold']) => cold<number>('a 449ms b|', { a: 100, b: 20 })

for (const [origin, start, next] of [['display', 40, 32], ['target', 100, 68]] as const) {
  test(`Motion · Switching at 450 ms from the previous ${origin} starts at ${start}`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const elapsed$ = frames(cold)
      const x$ = follow(targets(cold), elapsed$, 1000, origin)
      expectObservable(x$).toBe('z 399ms a 49ms b 399ms c 629ms (d|)', {
        z: 0, a: 40, b: start, c: next, d: 20
      })
      expectSubscriptions(elapsed$.subscriptions).toBe(['^ 449ms !', '450ms ^ 1029ms !'])
    })
  })
}

test('Motion · Closing at 425 ms cancels the clock and prevents the next Branch', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const targets$ = targets(cold)
    const elapsed$ = frames(cold)
    expectObservable(follow(targets$, elapsed$, 1000), '425ms !').toBe('z 399ms a', { z: 0, a: 40 })
    expectSubscriptions(targets$.subscriptions).toBe('^ 424ms !')
    expectSubscriptions(elapsed$.subscriptions).toBe('^ 424ms !')
  })
})

test('Motion · A second independent connection starts at zero while the first is halfway', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const elapsed$ = cold('500ms a 499ms b', { a: 500, b: 1000 })
    const x$ = follow(of(100), elapsed$, 1000)
    const positions = { z: 0, a: 50, b: 100 }
    expectObservable(x$).toBe('z 499ms a 499ms (b|)', positions)
    expectObservable(x$, '750ms ^').toBe('750ms z 499ms a 499ms (b|)', positions)
    expectSubscriptions(elapsed$.subscriptions).toBe(['^ 999ms !', '750ms ^ 999ms !'])
  })
})

function endOf(events: readonly Action[]): Vehicle {
  const results: Vehicle[] = []
  drive(of(...events)).pipe(last()).subscribe(state => results.push(state))
  assert.equal(results.length, 1)
  return results[0]
}

const actions = { a: { at: 0, acceleration: 4 }, b: { at: 500, acceleration: 0 }, c: { at: 1000 } }
const states = {
  a: { at: 0, x: 0, v: 0, acceleration: 4 },
  b: { at: 500, x: 0.5, v: 2, acceleration: 0 },
  c: { at: 1000, x: 1.5, v: 2, acceleration: 0 }
}

test('Motion · Releasing at 500 ms preserves velocity through the next frame', () => {
  clock().run(({ cold, expectObservable }) => {
    const sequence = 'a 499ms b 499ms (c|)'
    expectObservable(drive(cold(sequence, actions))).toBe(sequence, states)
  })
})

test('Motion · Inserting frames before and after the release leaves the final state unchanged', () => {
  for (const times of [[], [250, 750], [80, 175, 415, 501, 913, 990]]) {
    const events = [...Object.values(actions), ...times.map(at => ({ at }))].sort((a, b) => a.at - b.at)
    const final = endOf(events)
    assert.equal(final.at, 1000)
    assert.equal(final.acceleration, 0)
    assert.ok(Math.abs(final.x - 1.5) < 1e-12)
    assert.ok(Math.abs(final.v - 2) < 1e-12)
  }
})

test('Motion · A late view gets the current state and the last view closes the input', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const actions$ = cold('a 499ms b 499ms c', actions)
    const state$ = drive(actions$)
    expectObservable(state$, '800ms !').toBe('a 499ms b', states)
    expectObservable(state$, '750ms ^ 349ms !').toBe('750ms b 249ms c', states)
    expectSubscriptions(actions$.subscriptions).toBe('^ 1099ms !')
  })
})

test('Motion · Five icon updates and two gauge readings share one connection', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const sequence = 'A 29ms B 29ms C 29ms D 29ms E|'
    const samples$ = cold<string>(sequence)
    const { icon$, gauge$ } = monitor(samples$, 100)
    expectObservable(icon$).toBe(sequence)
    expectObservable(gauge$).toBe('A 119ms E|')
    expectSubscriptions(samples$.subscriptions).toBe('^ 120ms !')
  })
})

test('Redirect · A late first frame lands once, then closes the clock', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const elapsed$ = cold('1030ms a 9ms b', { a: 1030, b: 1040 })
    expectObservable(follow(of(100), elapsed$, 1000)).toBe('z 1029ms (a|)', { z: 0, a: 100 })
    expectSubscriptions(elapsed$.subscriptions).toBe('^ 1029ms !')
  })
})

test('Redirect · Describing a move opens no connection', () => {
  clock().run(({ cold, expectSubscriptions }) => {
    const input$ = targets(cold)
    const elapsed$ = frames(cold)
    follow(input$, elapsed$, 1000)
    expectSubscriptions(input$.subscriptions).toBe([])
    expectSubscriptions(elapsed$.subscriptions).toBe([])
  })
})

test('The time contract rejects invalid durations and backwards integration', () => {
  for (const d of [0, -10, NaN, Infinity]) {
    assert.throws(() => progress(of(5), d), RangeError)
  }
  assert.throws(() => advance(states.b, { at: 499 }), RangeError)
})

test('Coast · 100 release times and frame schedules agree with the area under the velocity curve', () => {
  const instant = integer({ min: 0, max: 1000 })
  check(property(instant, array(instant, { maxLength: 40 }), (release, times) => {
    const events: Action[] = [
      { at: 0, acceleration: 4 },
      { at: release, acceleration: 0 },
      ...times.map(at => ({ at })),
      { at: 1000 }
    ]
    const final = endOf(events.sort((a, b) => a.at - b.at))
    const seconds = release / 1000
    const speed = 4 * seconds
    // Triangle under the ramp, then rectangle under constant speed.
    const distance = seconds * speed / 2 + (1 - seconds) * speed
    assert.ok(Math.abs(final.x - distance) < 1e-12)
    assert.ok(Math.abs(final.v - speed) < 1e-12)
  }), { seed: 25, numRuns: 100 })
})

test('Coast · Removing the release changes both distance and speed', () => {
  assert.deepEqual(endOf([actions.a, actions.c]), { at: 1000, x: 2, v: 4, acceleration: 4 })
})

test('Monitor · Moving the throttle before the Split slows both views', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const samples$ = cold('A 29ms B 29ms C 29ms D 29ms E|')
    const shared$ = samples$.pipe(throttleTime(100), share())
    expectObservable(shared$).toBe('A 119ms E|')
    expectObservable(shared$).toBe('A 119ms E|')
    expectSubscriptions(samples$.subscriptions).toBe('^ 120ms !')
  })
})

test('Monitor · A gauge joining at 45 ms has its own first report and window', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const samples$ = cold('A 29ms B 29ms C 29ms D 29ms E|')
    const { icon$, gauge$ } = monitor(samples$, 100)
    expectObservable(icon$, '75ms !').toBe('A 29ms B 29ms C')
    expectObservable(gauge$, '45ms ^').toBe('60ms C 60ms |')
    expectSubscriptions(samples$.subscriptions).toBe('^ 120ms !')
  })
})

test('Lab · The offline copy uses the compiled workflows and installed RxJS bundle', () => {
  const read = (path: string) => readFileSync(new URL(path, import.meta.url), 'utf8').replaceAll('\r\n', '\n')
  const html = read('../examples/CF-25.html')
  const core = read('./CF-25.mjs').replace(/^import .*?;\n/, '').replaceAll('export function', 'function')
  assert.ok(html.includes(core.trim()), 'Synchronize the inline workflow with CF-25.mts')
  assert.ok(html.includes(read('../node_modules/rxjs/dist/bundles/rxjs.umd.min.js').trim()))
  assert.doesNotMatch(html, /<script[^>]+\bsrc=/i)
})

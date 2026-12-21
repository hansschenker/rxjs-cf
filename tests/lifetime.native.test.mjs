import assert from 'node:assert/strict'
import test from 'node:test'
import { readFileSync } from 'node:fs'
import {
  ReplaySubject, Subject, defer, finalize, of, share, shareReplay, takeUntil
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { activeId, advanceLifetime, beginLifetime } from '../dist-native/lifetime.js'
import { queueUntil } from '../dist-native/lifetime.native.js'
import { demonstrate } from '../examples/CF-07.mjs'

const virtual = script => {
  const clock = new TestScheduler((actual, expected) => assert.deepEqual(actual, expected))
  clock.run(helpers => script({ ...helpers, clock }))
}

const intervals = source => source.subscriptions.map(s => [s.subscribedFrame, s.unsubscribedFrame])

// Each subscription has its own cold requests. Each record is made at the observed boundary.
const observeQueue = (scope, signal, cancelAt, failA = false) => {
  const events = [], starts = []
  let links
  virtual(({ clock, hot, cold, flush }) => {
    const input = hot('10ms A 19ms B 9ms |')
    const control = hot(signal)
    const work = { A: cold(failA ? '50ms #' : '80ms (A|)'), B: cold('20ms (B|)') }
    const result = queueUntil(scope, input, control, id => {
      starts.push([clock.now(), id])
      return work[id]
    })
    assert.deepEqual(input.subscriptions, [])
    assert.deepEqual(control.subscriptions, [])
    const sub = result.subscribe({
      next: id => events.push([clock.now(), id]),
      complete: () => events.push([clock.now(), 'complete']),
      error: err => events.push([clock.now(), err])
    })
    if (cancelAt !== undefined) clock.schedule(() => sub.unsubscribe(), cancelAt)
    flush()
    links = { input: intervals(input), control: intervals(control), A: intervals(work.A), B: intervals(work.B) }
    assert.equal(sub.closed, true)
  })
  return { events, starts, links }
}

const drained = [[90, 'A'], [110, 'B'], [110, 'complete']]
const both = [[10, 'A'], [90, 'B']]

test('CF07-V01: input completes at 40, B starts at 90, output completes at 110', () => {
  assert.deepEqual(observeQueue('workflow', '-'), {
    events: drained, starts: both,
    links: { input: [[0, 40]], control: [[0, 110]], A: [[10, 90]], B: [[90, 110]] }
  })
})

test('CF07-V02: stopping input at 35 retains A and the waiting B', () => {
  assert.deepEqual(observeQueue('input', '35ms s'), {
    events: drained, starts: both,
    links: { input: [[0, 35]], control: [[0, 35]], A: [[10, 90]], B: [[90, 110]] }
  })
})

test('CF07-V02: stopping the workflow at 35 completes the viewer and cancels A', () => {
  assert.deepEqual(observeQueue('workflow', '35ms s'), {
    events: [[35, 'complete']], starts: [[10, 'A']],
    links: { input: [[0, 35]], control: [[0, 35]], A: [[10, 35]], B: [] }
  })
})

test('CF07-V02: after input ends only the workflow stop is still listening', () => {
  const inputOnly = observeQueue('input', '60ms s')
  assert.deepEqual(inputOnly.links.control, [[0, 40]])
  assert.deepEqual(inputOnly.events, drained)
  assert.deepEqual(observeQueue('workflow', '60ms s'), {
    events: [[60, 'complete']], starts: [[10, 'A']],
    links: { input: [[0, 40]], control: [[0, 60]], A: [[10, 60]], B: [] }
  })
})

test('CF07-V04: viewer cancellation has the same releases as stop but sends no terminal', () => {
  const cancelled = observeQueue('workflow', '-', 35)
  assert.deepEqual(cancelled.links, observeQueue('workflow', '35ms s').links)
  assert.deepEqual(cancelled.events, [])
  assert.deepEqual(cancelled.starts, [[10, 'A']])
})

test('CF07-V04: control completion is silent, control error fails the active workflow', () => {
  const silent = observeQueue('workflow', '35ms |')
  assert.deepEqual(silent.events, drained)
  assert.deepEqual(silent.links.control, [[0, 35]])
  const failed = observeQueue('workflow', '35ms #')
  assert.deepEqual(failed.events, [[35, 'error']])
  assert.deepEqual(failed.links, observeQueue('workflow', '35ms s').links)
})

test('CF07-V04: A failing during draining discards B and preserves the error', () => {
  const failed = observeQueue('input', '35ms s', undefined, true)
  assert.deepEqual(failed.events, [[60, 'error']])
  assert.deepEqual(failed.links.A, [[10, 60]])
  assert.deepEqual(failed.links.B, [])
  assert.deepEqual(failed.starts, [[10, 'A']])
})

test('CF07-V06: a remembered false blocks activation, a past unretained stop does not', () => {
  for (const [stop, expected] of [[new ReplaySubject(1), ['complete']], [new Subject(), ['open', 'A', 'complete']]]) {
    const log = []
    stop.next(false)
    stop.complete()
    defer(() => { log.push('open'); return of('A') }).pipe(takeUntil(stop)).subscribe({
      next: x => log.push(x), complete: () => log.push('complete')
    })
    assert.deepEqual(log, expected)
  }
})

test('CF07-V07: one viewer leaves, the last releases, a later viewer starts a fresh generation', () => {
  virtual(({ clock, cold, flush }) => {
    const sensor = cold('10ms a 19ms b 19ms c')
    const ends = [], seen = []
    const stream = sensor.pipe(finalize(() => ends.push(clock.now())), share())
    const open = name => stream.subscribe(value => seen.push([clock.now(), name, value]))
    const a = open('A')
    clock.schedule(() => {
      const b = open('B')
      clock.schedule(() => b.unsubscribe(), 25)
    }, 15)
    clock.schedule(() => a.unsubscribe(), 20)
    clock.schedule(() => {
      const c = open('C')
      clock.schedule(() => c.unsubscribe(), 15)
    }, 60)
    flush()
    assert.deepEqual(seen, [[10, 'A', 'a'], [30, 'B', 'b'], [70, 'C', 'a']])
    assert.deepEqual(intervals(sensor), [[0, 40], [60, 75]])
    assert.deepEqual(ends, [40, 75])
  })
})

test('CF07-V07: a stop before share ends both views, a stop after share targets one', () => {
  for (const together of [true, false]) {
    const stop = new Subject()
    const sensor = new Subject()
    const log = []
    const shared = together ? sensor.pipe(takeUntil(stop), share()) : sensor.pipe(share())
    const viewA = together ? shared : shared.pipe(takeUntil(stop))
    viewA.subscribe({ complete: () => log.push('A complete') })
    const b = shared.subscribe({ next: x => log.push(x), complete: () => log.push('B complete') })
    stop.next('close')
    sensor.next('B still sees this')
    assert.deepEqual(log, ['A complete', together ? 'B complete' : 'B still sees this'])
    assert.equal(b.closed, together)
    b.unsubscribe()
  }
})

test('CF07-V08: releasing an observation can leave external work running', () => {
  virtual(({ clock }) => {
    const log = []
    const external = new Subject()
    clock.schedule(() => external.next('later'), 10)
    const view = external.pipe(finalize(() => log.push('viewer released'))).subscribe(x => log.push(x))
    const other = external.subscribe(x => log.push(x))
    clock.schedule(() => view.unsubscribe(), 5)
    clock.schedule(() => {
      assert.deepEqual(log, ['viewer released', 'later'])
      other.unsubscribe()
    }, 11)
  })
})

test('CF07-V09: demo distinguishes immediate completion, queue draining and cancellation', () => {
  const url = new URL('../docs/CF-07-contract.json', import.meta.url)
  const { expected, projection } = JSON.parse(readFileSync(url, 'utf8')).demo
  const deliveries = log => log.filter(([, action]) => projection.includes(action.split(' ')[0]))
  assert.deepEqual(deliveries(demonstrate('input')), expected.input)
  assert.deepEqual(deliveries(demonstrate('workflow')), expected.workflow)
  assert.deepEqual(deliveries(demonstrate('workflow', true)), expected.cancel)
})

// Independent event schedule for this fixture. A and B each emit exactly once
// when they finish. No events occur together in the generated cases.
const predictQueue = (scope, cause, at) => {
  const script = [
    [10, { kind: 'admit', id: 'A' }],
    [30, { kind: 'admit', id: 'B' }],
    [40, { kind: 'inputComplete' }],
    [90, { kind: 'innerComplete', id: 'A' }],
    [110, { kind: 'innerComplete', id: 'B' }],
    [at, { kind: cause }]
  ].sort(([a], [b]) => a - b)
  const events = [], starts = [], links = { input: [], control: [], A: [], B: [] }
  let state = beginLifetime()
  for (const [time, event] of script) {
    const active = activeId(state)
    if (event.kind === 'innerComplete' && event.id === active) events.push([time, active])
    const next = advanceLifetime(scope, state, event)
    if (state.phase === 'accepting' && next.phase !== 'accepting') {
      links.input.push([0, time])
      if (scope === 'input') links.control.push([0, time])
    }
    const following = activeId(next)
    if (active !== following) {
      if (active) links[active][0].push(time)
      if (following) {
        starts.push([time, following])
        links[following].push([time])
      }
    }
    if (next.phase === 'closed') {
      if (scope === 'workflow') links.control.push([0, time])
      if (next.reason !== 'cancel') events.push([time, next.reason])
      break
    }
    state = next
  }
  return { events, starts, links }
}

test('CF07-V10: native events, projections and intervals agree with the independent model in 444 cases', () => {
  let cases = 0
  for (const scope of ['input', 'workflow']) {
    for (const cause of ['stop', 'cancel']) {
      for (let at = 0; at <= 115; at++) {
        if ([10, 30, 40, 90, 110].includes(at)) continue
        const actual = cause === 'stop'
          ? observeQueue(scope, at + 'ms s')
          : observeQueue(scope, '-', at)
        assert.deepEqual(actual, predictQueue(scope, cause, at), [scope, cause, at].join(' '))
        cases++
      }
    }
  }
  assert.equal(cases, 444)
})

test('CF07-V07: a private control failure releases A once, the shared source can still fail B', () => {
  const sensor = new Subject()
  const stopA = new Subject()
  const log = []
  const shared = sensor.pipe(finalize(() => log.push('release sensor observation')), share())
  const open = (name, source) => source.pipe(finalize(() => log.push('release ' + name))).subscribe({
    next: value => log.push([name, value]),
    error: message => log.push([name, message])
  })
  const a = open('A', shared.pipe(takeUntil(stopA)))
  const b = open('B', shared)
  stopA.error('private failure')
  a.unsubscribe()
  assert.deepEqual(log, [['A', 'private failure'], 'release A'])
  sensor.next('pear')
  sensor.error('sensor failure')
  b.unsubscribe()
  assert.deepEqual(log.slice(2, 4), [['B', 'pear'], ['B', 'sensor failure']])
  assert.deepEqual(log.slice(4).sort(), ['release B', 'release sensor observation'])
})

test('CF07-V08: completed replay storage can outlive the connection it describes', () => {
  const history = []
  const shared = defer(() => {
    history.push('open')
    return of('x').pipe(finalize(() => history.push('release')))
  }).pipe(shareReplay({ bufferSize: 1, refCount: true }))
  for (const name of ['A', 'B']) {
    shared.subscribe({
      next: value => history.push([name, value]),
      complete: () => history.push([name, 'complete'])
    })
  }
  assert.deepEqual(history, [
    'open', ['A', 'x'], ['A', 'complete'], 'release',
    ['B', 'x'], ['B', 'complete']
  ])
})

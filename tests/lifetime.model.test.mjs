import assert from 'node:assert/strict'
import test from 'node:test'
import { activeId, advanceLifetime, beginLifetime } from '../dist/lifetime.js'

const admit = id => ({ kind: 'admit', id })
const finish = id => ({ kind: 'innerComplete', id })
const stop = { kind: 'stop' }
const inputComplete = { kind: 'inputComplete' }
const run = (scope, ...events) =>
  events.reduce((state, event) => advanceLifetime(scope, state, event), beginLifetime())
const closed = reason => ({ phase: 'closed', reason })

test('CF07-V01: waiting B can start after input completion', () => {
  const old = run('input', admit('A'), admit('B'), inputComplete)
  const next = advanceLifetime('input', old, finish('A'))
  assert.deepEqual(old, { phase: 'draining', work: ['A', 'B'] })
  assert.equal(activeId(old), 'A')
  assert.deepEqual(next, { phase: 'draining', work: ['B'] })
  assert.deepEqual(advanceLifetime('input', next, finish('B')), closed('complete'))
})

test('CF07-V02: the stop boundary determines whether the queue survives', () => {
  const accepted = [admit('A'), admit('B')]
  assert.deepEqual(run('input', ...accepted, stop, admit('C')), { phase: 'draining', work: ['A', 'B'] })
  assert.deepEqual(run('workflow', ...accepted, stop), closed('complete'))
  assert.deepEqual(run('workflow', ...accepted, inputComplete, stop), closed('complete'))
  assert.deepEqual(run('input', stop), closed('complete'))
})

test('CF07-V03: only completion of the active occurrence releases its slot', () => {
  const current = run('input', admit('A'), admit('B'))
  assert.equal(advanceLifetime('input', current, finish('B')), current)
  assert.deepEqual(run('input', admit('A'), finish('A')), beginLifetime())
  assert.equal(activeId(run('input', admit('A'), finish('A'), admit('C'))), 'C')
})

test('CF07-V04: cancellation and failure close without starting queued work', () => {
  for (const kind of ['error', 'cancel']) {
    for (const scope of ['input', 'workflow']) {
      const result = run(scope, admit('A'), admit('B'), inputComplete, { kind })
      assert.deepEqual(result, closed(kind))
      assert.equal(activeId(result), undefined)
    }
  }
})

test('CF07-V05: every closed state is absorbing', () => {
  for (const reason of ['complete', 'cancel', 'error']) {
    for (const event of [admit('x'), finish('x'), stop, inputComplete, { kind: 'cancel' }, { kind: 'error' }]) {
      const state = closed(reason)
      assert.equal(advanceLifetime('workflow', state, event), state)
    }
  }
})

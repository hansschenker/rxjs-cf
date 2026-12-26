// CF-26 · Run with npm run test:cf26. All times are virtual milliseconds.
import test from 'node:test'
import assert from 'node:assert/strict'
import { assert as check, integer, property } from 'fast-check'
import { of, tap, timer } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { paceReads, queueTickets, shareReceipts, shareTickets } from './CF-26.mjs'

const clock = () => new TestScheduler(assert.deepEqual)

for (const [run, readTimes] of [
  [queueTickets, [0, 0, 0]],
  [paceReads, [0, 1000, 2000]]
] as const) {
  test(`${run.name} · Read at ${readTimes.join(', ')} ms and print one ticket at a time`, () => {
    const time = clock()
    const reads: number[] = []
    const starts: [string, number][] = []
    time.run(({ cold, expectObservable }) => {
      const readOne = () => {
        const ticket = 'ABC'[reads.length]
        reads.push(time.now())
        return of(ticket)
      }
      const print = (ticket: string) => cold('1000ms (r|)', { r: ticket }).pipe(
        tap({ subscribe: () => starts.push([ticket, time.now()]) })
      )
      const receipts$ = run(readOne, print)
      assert.deepEqual(reads, [])
      expectObservable(receipts$).toBe('1000ms A 999ms B 999ms (C|)')
    })
    assert.deepEqual(reads, readTimes)
    assert.deepEqual(starts, [['A', 0], ['B', 1000], ['C', 2000]])
  })

  test(`${run.name} · Closing at 1500 ms cancels B and prevents C from starting`, () => {
    const time = clock()
    const reads: number[] = []
    time.run(({ cold, expectObservable, expectSubscriptions }) => {
      const readOne = () => {
        reads.push(time.now())
        return of('ABC'[reads.length - 1])
      }
      const work$ = cold('1000ms (x|)')
      expectObservable(run(readOne, () => work$), '1500ms !').toBe('1000ms x')
      expectSubscriptions(work$.subscriptions).toBe(['^ 999ms !', '1000ms ^ 499ms !'])
    })
    assert.deepEqual(reads, readTimes.filter(t => t < 1500))
  })
}

test('Pace · An early receipt leaves the next read waiting for completion', () => {
  const time = clock()
  const reads: number[] = []
  time.run(({ cold, expectObservable }) => {
    const readOne = () => {
      reads.push(time.now())
      return of('A')
    }
    const print = () => cold('200ms r 799ms |')
    expectObservable(paceReads(readOne, print)).toBe('200ms r 999ms r 999ms r 799ms |')
  })
  assert.deepEqual(reads, [0, 1000, 2000])
})

test('Pace · A slow reader must also complete before the next read', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const read$ = cold('a 499ms |')
    const print$ = cold('100ms (r|)')
    expectObservable(paceReads(() => read$, () => print$)).toBe('100ms r 499ms r 499ms r 399ms |')
    expectSubscriptions(read$.subscriptions).toBe(['^ 499ms !', '500ms ^ 499ms !', '1000ms ^ 499ms !'])
  })
})

test('Pace · A printer failure stops the Loop before the next read', () => {
  let reads = 0
  clock().run(({ cold, expectObservable }) => {
    const receipts$ = paceReads(() => of(++reads), () => cold('50ms #'))
    expectObservable(receipts$).toBe('50ms #')
  })
  assert.equal(reads, 1)
})

test('Queue and Pace · 100 print schedules give identical receipt times but different read times', () => {
  const duration = integer({ min: 1, max: 2000 })
  check(property(duration, duration, duration, (a, b, c) => {
    for (const run of [queueTickets, paceReads]) {
      const time = clock()
      const reads: number[] = []
      const receipts: number[] = []
      const readOne = () => {
        const delay = [a, b, c][reads.length]
        reads.push(time.now())
        return of(delay)
      }
      time.run(() => {
        run(readOne, delay => timer(delay)).subscribe(() => receipts.push(time.now()))
      })
      assert.deepEqual(reads, run === queueTickets ? [0, 0, 0] : [0, a, a + b])
      assert.deepEqual(receipts, [a, a + b, a + b + c])
    }
  }), { seed: 26, numRuns: 100 })
})

for (const [run, copies] of [[shareTickets, 2], [shareReceipts, 1]] as const) {
  test(`${run.name} · Both displays receive A with ${copies} print start(s)`, () => {
    clock().run(({ cold, expectObservable, expectSubscriptions }) => {
      const tickets$ = cold('10ms A|')
      const work$ = cold('1000ms (A|)')
      const receipts$ = run(tickets$, () => work$)
      expectObservable(receipts$).toBe('1010ms (A|)')
      expectObservable(receipts$).toBe('1010ms (A|)')
      expectSubscriptions(tickets$.subscriptions).toBe('^ 10ms !')
      expectSubscriptions(work$.subscriptions).toBe(Array(copies).fill('10ms ^ 999ms !'))
    })
  })
}

test('Share · A late display sees the next receipt without replaying the previous one', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const tickets$ = cold<string>('A 1499ms B|')
    const receipts$ = shareReceipts(tickets$, ticket => cold('1000ms (r|)', { r: ticket }))
    expectObservable(receipts$).toBe('1000ms A 1499ms (B|)')
    expectObservable(receipts$, '1200ms ^').toBe('2500ms (B|)')
    expectSubscriptions(tickets$.subscriptions).toBe('^ 1500ms !')
  })
})

test('Share · The last display to leave cancels the unfinished print', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const work$ = cold('1000ms (r|)')
    const receipts$ = shareReceipts(cold('10ms A|'), () => work$)
    expectObservable(receipts$, '100ms !').toBe('')
    expectObservable(receipts$, '500ms !').toBe('')
    expectSubscriptions(work$.subscriptions).toBe('10ms ^ 489ms !')
  })
})

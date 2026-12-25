// Run npm run test:cf24. A frame is one virtual millisecond.
import { test } from 'node:test'
import { deepStrictEqual as equal } from 'node:assert'
import { array, constantFrom, property, assert as check } from 'fast-check'
import { EMPTY, mergeMap, of, type Observable } from 'rxjs'
import { TestScheduler, type RunHelpers } from 'rxjs/testing'
import { createResults, type LoadPage, type Page } from './CF-24.mjs'

const clock = () => new TestScheduler((actual, expected) => equal(actual, expected))
const lists = { a: ['A', 'B'], b: ['A', 'B', 'C', 'D'], c: ['A', 'B', 'C', 'D', 'E'] }
const counts = { a: 2, b: 4, c: 5 }
const history = '10ms a 9ms b 9ms (c|)'

const fixture = (cold: RunHelpers['cold']) => {
  const first = cold<Page>('10ms (p|)', { p: { items: ['A', 'B'], next: '/middle' } })
  const middle = cold<Page>('10ms (p|)', { p: { items: ['C', 'D'], next: '/last' } })
  const last = cold<Page>('10ms (p|)', { p: { items: ['E'], next: null } })
  const other = cold<Page>('10ms (p|)', { p: { items: ['X'], next: null } })
  const pages: Record<string, Observable<Page>> = {
    '/first': first, '/middle': middle, '/last': last, '/other': other
  }
  const loadPage: LoadPage = url => pages[url]
  return { first, middle, last, other, loadPage }
}

test('1 · Creating the workflow opens no connections', () => {
  clock().run(({ cold, expectSubscriptions }) => {
    const search = cold('s|', { s: '/first' })
    const { first, loadPage } = fixture(cold)
    createResults(search, EMPTY, loadPage)
    expectSubscriptions(search.subscriptions).toBe([])
    expectSubscriptions(first.subscriptions).toBe([])
  })
})

test('2 · Two views see all three prefixes through one sequence of requests', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first, middle, last, loadPage } = fixture(cold)
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$).toBe(history, lists)
    expectObservable(count$).toBe(history, counts)
    expectSubscriptions(first.subscriptions).toBe('^ 9ms !')
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 9ms !')
    expectSubscriptions(last.subscriptions).toBe('20ms ^ 9ms !')
  })
})

test('3 · A single projection with mergeMap follows just one link', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first, loadPage, last } = fixture(cold)
    const loadNextPage = (page: Page) => page.next === null ? EMPTY : loadPage(page.next)
    const oneHop$ = first.pipe(mergeMap(loadNextPage, 1))
    expectObservable(oneHop$).toBe('20ms (p|)', { p: { items: ['C', 'D'], next: '/last' } })
    expectSubscriptions(last.subscriptions).toBe([])
  })
})

test('4 · An empty page with a next link still leads to more data', () => {
  clock().run(({ cold, expectObservable }) => {
    const { last } = fixture(cold)
    const empty = cold<Page>('10ms (p|)', { p: { items: [], next: '/last' } })
    const loadPage: LoadPage = url => url === '/empty' ? empty : last
    const { items$ } = createResults(of('/empty'), EMPTY, loadPage)
    expectObservable(items$).toBe('10ms a 9ms (b|)', { a: [], b: ['E'] })
  })
})

test('5 · Closing the only view at 15 ms cancels page two and prevents page three', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { middle, last, loadPage } = fixture(cold)
    const { items$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$, '15ms !').toBe('10ms a', lists)
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 4ms !')
    expectSubscriptions(last.subscriptions).toBe([])
  })
})

test('6 · The count stays connected after the list leaves and receives the final total', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { middle, last, loadPage } = fixture(cold)
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$, '15ms !').toBe('10ms a', lists)
    expectObservable(count$, '12ms ^').toBe('12ms a 7ms b 9ms (c|)', counts)
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 9ms !')
    expectSubscriptions(last.subscriptions).toBe('20ms ^ 9ms !')
  })
})

test('7 · Refresh replaces the old Branch and resets its accumulation', () => {
  clock().run(({ cold, hot, expectObservable, expectSubscriptions }) => {
    const { middle, last, other, loadPage } = fixture(cold)
    const refreshes$ = hot('15ms (r|)', { r: '/other' })
    const { items$ } = createResults(of('/first'), refreshes$, loadPage)
    expectObservable(items$).toBe('10ms a 14ms (x|)', { a: lists.a, x: ['X'] })
    expectSubscriptions(middle.subscriptions).toBe('10ms ^ 4ms !')
    expectSubscriptions(last.subscriptions).toBe([])
    expectSubscriptions(other.subscriptions).toBe('15ms ^ 9ms !')
  })
})

test('8 · Ending a page chain leaves the Join listening for another search', () => {
  clock().run(({ cold, hot, expectObservable }) => {
    const { loadPage } = fixture(cold)
    const searches$ = hot('s 39ms t 19ms |', { s: '/first', t: '/other' })
    const { count$ } = createResults(searches$, EMPTY, loadPage)
    expectObservable(count$).toBe('10ms a 9ms b 9ms c 19ms x 9ms |', { ...counts, x: 1 })
  })
})

test('9 · A failed request ends both views without a successful final total', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first } = fixture(cold)
    const failure = new Error('Page unavailable')
    const failed = cold<Page>('10ms #', undefined, failure)
    const loadPage: LoadPage = url => url === '/first' ? first : failed
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    expectObservable(items$).toBe('10ms a 9ms #', lists, failure)
    expectObservable(count$).toBe('10ms a 9ms #', counts, failure)
    expectSubscriptions(failed.subscriptions).toBe('10ms ^ 9ms !')
  })
})

test('10 · Every prefix matches concatenation across 100 generated page chains', () => {
  const batch = array(constantFrom('A', 'B', 'C'), { maxLength: 5 })
  const chains = array(batch, { minLength: 1, maxLength: 12 })
  check(property(chains, pages => {
    const requests: number[] = []
    const seen: (readonly string[])[] = []
    let completed = false
    const loadPage: LoadPage = url => {
      const i = Number(url)
      requests.push(i)
      return of({ items: pages[i], next: i + 1 < pages.length ? String(i + 1) : null })
    }
    const { items$ } = createResults(of('0'), EMPTY, loadPage)
    items$.subscribe({
      next: items => seen.push(items),
      complete: () => { completed = true }
    })
    equal(requests, pages.map((_, i) => i))
    equal(seen, pages.map((_, i) => pages.slice(0, i + 1).flat()))
    equal(completed, true)
  }), { numRuns: 100, seed: 24 })
})

// Level 2. Compare with check 2. The inputs and page delays stay fixed.
test('11 · Identical list and count histories can hide six requests instead of three', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const { first, middle, last, loadPage } = fixture(cold)
    const searches$ = of('/first')
    const list = createResults(searches$, EMPTY, loadPage)
    const badge = createResults(searches$, EMPTY, loadPage)

    expectObservable(list.items$).toBe(history, lists)
    expectObservable(badge.count$).toBe(history, counts)
    expectSubscriptions(first.subscriptions).toBe(['^ 9ms !', '^ 9ms !'])
    expectSubscriptions(middle.subscriptions).toBe(['10ms ^ 9ms !', '10ms ^ 9ms !'])
    expectSubscriptions(last.subscriptions).toBe(['20ms ^ 9ms !', '20ms ^ 9ms !'])
  })
})

test('12 · A badge joining at 12 ms reads the replay now or waits for its own first page', () => {
  clock().run(({ cold, expectObservable, expectSubscriptions }) => {
    const shared = fixture(cold)
    const separate = fixture(cold)
    const searches$ = of('/first')
    const both = createResults(searches$, EMPTY, shared.loadPage)
    const list = createResults(searches$, EMPTY, separate.loadPage)
    const badge = createResults(searches$, EMPTY, separate.loadPage)

    expectObservable(both.items$).toBe(history, lists)
    expectObservable(list.items$).toBe(history, lists)
    expectObservable(both.count$, '12ms ^').toBe('12ms a 7ms b 9ms (c|)', counts)
    expectObservable(badge.count$, '12ms ^').toBe('22ms a 9ms b 9ms (c|)', counts)
    expectSubscriptions(shared.first.subscriptions).toBe('^ 9ms !')
    expectSubscriptions(separate.first.subscriptions).toBe(['^ 9ms !', '12ms ^ 9ms !'])
    expectSubscriptions(shared.last.subscriptions).toBe('20ms ^ 9ms !')
    expectSubscriptions(separate.last.subscriptions).toBe(['20ms ^ 9ms !', '32ms ^ 9ms !'])
  })
})

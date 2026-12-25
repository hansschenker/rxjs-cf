// CF-24 — The Topology of Reactive Computation
// Run npm run test:cf24, then node dist-native/CF-24.mjs for the trace.
import { pathToFileURL } from 'node:url'
import {
  EMPTY, expand, map, merge, of, scan, shareReplay, switchMap, type Observable
} from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

export type Page = {
  items: readonly string[]
  next: string | null
}

// Each URL describes one on-demand request that emits one page and completes.
export type LoadPage = (url: string) => Observable<Page>

const initialItems: readonly string[] = []
const appendItems = (items: readonly string[], page: Page) => [...items, ...page.items]
const countItems = (items: readonly string[]) => items.length

export const createResults = (
  searches$: Observable<string>,
  refreshes$: Observable<string>,
  loadPage: LoadPage
) => {
  const loadNextPage = (page: Page) =>
    page.next === null ? EMPTY : loadPage(page.next)

  const items$ = merge(searches$, refreshes$).pipe(
    switchMap(firstUrl => loadPage(firstUrl).pipe(
      expand(loadNextPage, 1),
      scan(appendItems, initialItems)
    )),
    shareReplay({ bufferSize: 1, refCount: true })
  )

  const count$ = items$.pipe(
    map(countItems)
  )

  return { items$, count$ }
}

// A single search and two views. No browser, server or real-time delays.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const pages: Record<string, Page> = {
    '/first': { items: ['A', 'B'], next: '/middle' },
    '/middle': { items: ['C', 'D'], next: '/last' },
    '/last': { items: ['E'], next: null }
  }
  const clock = new TestScheduler(() => {})
  const log = (message: string) => console.log(`${clock.now()} ms  ${message}`)
  clock.run(({ cold }) => {
    const loadPage: LoadPage = url => cold('10ms (p|)', { p: pages[url] })
    const { items$, count$ } = createResults(of('/first'), EMPTY, loadPage)
    items$.subscribe({
      next: items => log(`List   ${items.join(', ')}`),
      complete: () => log('List complete')
    })
    count$.subscribe({
      next: count => log(`Count  ${count}`),
      complete: () => log('Count complete')
    })
  })
}

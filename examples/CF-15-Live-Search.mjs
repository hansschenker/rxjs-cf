// From the repository root, run node examples/CF-15-Live-Search.mjs
import { pathToFileURL } from 'node:url'
import { debounceTime, defer, switchMap, takeUntil, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'

// One subscription per view. Confirm can release pending text once.
// Leaving the view ends the entire search, including any final request.
export const confirmThenLeave = (input$, confirm$, leave$, search) => input$.pipe(
  takeUntil(confirm$),
  debounceTime(100),
  switchMap(search),
  takeUntil(leave$)
)

// The demo uses virtual milliseconds and makes no network requests.
// Importing this module only defines the workflow.
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const run = (title, leaveAt) => {
    console.log(title)
    const clock = new TestScheduler(() => {})
    const log = message => console.log(`  ${clock.now()} ms  ${message}`)
    clock.run(({ hot, cold }) => {
      const input$ = hot('a 79ms b 69ms c').pipe(tap(q => log(`Receive "${q}"`)))
      const confirm$ = hot('120ms s').pipe(tap(() => log('Confirm and stop accepting edits')))
      const leave$ = hot(`${leaveAt}ms l`).pipe(tap(() => log('Leave the view')))
      const search = query => defer(() => {
        log(`Start request for "${query}"`)
        return cold('100ms (r|)', { r: query }).pipe(
          tap({ unsubscribe: () => log(`Cancel request for "${query}"`) })
        )
      })
      confirmThenLeave(input$, confirm$, leave$, search).subscribe({
        next: q => log(`Display result for "${q}"`),
        complete: () => log('Complete the view subscription')
      })
    })
  }

  run('Confirm at 120 ms and stay for the result', 250)
  run('Confirm at 120 ms and leave at 150 ms', 150)
}

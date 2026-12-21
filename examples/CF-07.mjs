import { pathToFileURL } from 'node:url'
import { NEVER, defer, finalize, tap } from 'rxjs'
import { TestScheduler } from 'rxjs/testing'
import { queueUntil } from '../dist-native/lifetime.native.js'

// Run with npm run example:lifetime. No network, wall clock or hidden subscriptions.
export const demonstrate = (scope, cancel = false) => {
  const clock = new TestScheduler(() => {})
  const history = []
  const record = action => history.push([clock.now(), action])

  clock.run(({ hot, cold }) => {
    const input$ = hot('10ms A 19ms B 9ms |').pipe(
      tap(id => record('Receive ' + id)),
      finalize(() => record('Release input'))
    )
    const stop$ = cancel ? NEVER : hot('35ms s').pipe(tap(() => record('Stop ' + scope)))
    const start = id => defer(() => {
      record('Start ' + id)
      return cold(id === 'A' ? '80ms (x|)' : '20ms (x|)', { x: id }).pipe(
        finalize(() => record('Release ' + id))
      )
    })
    const subscription = queueUntil(scope, input$, stop$, start).subscribe({
      next: id => record('Deliver ' + id),
      complete: () => record('Complete')
    })
    if (cancel) clock.schedule(() => {
      record('Viewer cancels')
      subscription.unsubscribe()
    }, 35)
  })
  return history
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  for (const [title, scope, cancel] of [
    ['Close the input', 'input', false],
    ['End the workflow', 'workflow', false],
    ['Viewer cancels', 'workflow', true]
  ]) {
    console.log('\n' + title)
    for (const [at, action] of demonstrate(scope, cancel)) console.log('  ' + at + ' ms  ' + action)
  }
}

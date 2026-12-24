import test from 'node:test';
import assert from 'node:assert/strict';
import { Observable, Subject, of, scan, map, startWith, shareReplay, takeUntil } from 'rxjs';

// A minimal teaching model, independent of any browser or game library.
// Input dt is in seconds, while position is in arbitrary distance units.
const initial = Object.freeze({ x: 0, pointerX: 0 });
const update = (state, { dt, pointerX }) => ({
  x: state.x + 2 * dt,
  pointerX
});
const view = ({ x, pointerX }) => ({ markerX: x, paddleX: pointerX });

const engine = (input$) => input$.pipe(
  scan(update, initial),
  startWith(initial),
  map(view)
);

const history = [
  { dt: 0.25, pointerX: 3 },
  { dt: 0.75, pointerX: 7 }
];
const expected = [
  { markerX: 0, paddleX: 0 },
  { markerX: 0.5, paddleX: 3 },
  { markerX: 2, paddleX: 7 }
];

test('recorded input reproduces the view history without a real world adapter', () => {
  const views = [];
  engine(of(...history)).subscribe(value => views.push(value));
  assert.deepEqual(views, expected);
});

test('describing a workflow does not activate its on-demand input', () => {
  let starts = 0;
  const input$ = new Observable(subscriber => {
    starts++;
    subscriber.complete();
  });
  const output$ = engine(input$);
  assert.equal(starts, 0);
  output$.subscribe();
  assert.equal(starts, 1);
});

test('time is supplied by input and zero elapsed time moves only the paddle', () => {
  const views = [];
  engine(of({ dt: 0, pointerX: 9 })).subscribe(value => views.push(value));
  assert.deepEqual(views, [expected[0], { markerX: 0, paddleX: 9 }]);
});

test('private connections maintain independent state', () => {
  const input$ = new Subject();
  const output$ = engine(input$);
  const a = [], b = [];
  const first = output$.subscribe(value => a.push(value));
  input$.next(history[0]);
  const second = output$.subscribe(value => b.push(value));
  input$.next(history[1]);
  assert.deepEqual(a, expected);
  assert.deepEqual(b, [expected[0], { markerX: 1.5, paddleX: 7 }]);
  first.unsubscribe();
  second.unsubscribe();
});

test('shared connections replay one current snapshot and share subsequent work', () => {
  const input$ = new Subject();
  let connections = 0;
  const instrumented$ = new Observable(subscriber => {
    connections++;
    return input$.subscribe(subscriber);
  });
  const output$ = engine(instrumented$).pipe(
    shareReplay({ bufferSize: 1, refCount: true })
  );
  const a = [], b = [];
  const first = output$.subscribe(value => a.push(value));
  input$.next(history[0]);
  const second = output$.subscribe(value => b.push(value));
  first.unsubscribe();
  input$.next(history[1]);
  assert.deepEqual(a, expected.slice(0, 2));
  assert.deepEqual(b, expected.slice(1));
  assert.equal(connections, 1);
  second.unsubscribe();
  assert.equal(input$.observed, false);
});

test('closing the engine releases its input and prevents later output', () => {
  const input$ = new Subject();
  const stop$ = new Subject();
  let releases = 0;
  const instrumented$ = new Observable(subscriber => {
    const connection = input$.subscribe(subscriber);
    return () => { releases++; connection.unsubscribe(); };
  });
  const views = [];
  let completed = false;
  engine(instrumented$).pipe(takeUntil(stop$)).subscribe({
    next: value => views.push(value),
    complete: () => { completed = true; }
  });
  input$.next(history[0]);
  stop$.next();
  input$.next(history[1]);
  assert.deepEqual(views, expected.slice(0, 2));
  assert.equal(completed, true);
  assert.equal(releases, 1);
});

test('an external action caused by output can become a subsequent input', () => {
  const recorded = [];
  // Use a finite input trace to model a user observing the first rendered
  // marker and responding on the next frame, without reentrant feedback.
  const input$ = new Subject();
  const connection = engine(input$).subscribe(value => recorded.push(value));
  input$.next({ dt: 0.25, pointerX: 0 });
  const observedMarker = recorded.at(-1).markerX;
  input$.next({ dt: 0.25, pointerX: observedMarker });
  assert.deepEqual(recorded.at(-1), { markerX: 1, paddleX: 0.5 });
  connection.unsubscribe();
});

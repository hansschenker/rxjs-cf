import { test } from 'node:test';
import assert from 'node:assert/strict';
import { BehaviorSubject, Observable, Subject, EMPTY, of } from 'rxjs';
import { TestScheduler } from 'rxjs/testing';
import { coherentTotal, latestAvailableTotal, latestCoherentQuote } from '../dist-native/rxjs-examples.js';

test('diamond produces mixed intermediate value; coherent projection does not',()=>{
  const source$=new BehaviorSubject(1);const mixed=[], coherent=[];
  const a=latestAvailableTotal(source$).subscribe(v=>mixed.push(v));const b=coherentTotal(source$).subscribe(v=>coherent.push(v));
  source$.next(2);assert.deepEqual(mixed,[5,7,10]);assert.deepEqual(coherent,[5,10]);a.unsubscribe();b.unsubscribe();
});
test('latest revision closes obsolete branch observations and waits after outer completion',()=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  scheduler.run(({hot,cold,expectObservable,expectSubscriptions})=>{
    const x={revision:1,value:1}, y={revision:2,value:2};
    const input$=hot('a--b-|',{a:x,b:y});
    const a1=cold('----a|',{a:2}),b1=cold('------b|',{b:3});
    const a2=cold('-a|',{a:4}),b2=cold('----b|',{b:6});
    const quote$=latestCoherentQuote(input$, r=>r.revision===1?a1:a2, r=>r.revision===1?b1:b2);
    expectObservable(quote$).toBe('-------(q|)',{q:{revision:2,a:4,b:6}});
    expectSubscriptions(a1.subscriptions).toBe('^--!');expectSubscriptions(b1.subscriptions).toBe('^--!');
    expectSubscriptions(a2.subscriptions).toBe('---^!');expectSubscriptions(b2.subscriptions).toBe('---^---!');
  });
});
test('first role result is retained; each cold connection executes independently',()=>{
  let sourceConnections=0, aCalls=0,bCalls=0;
  const input$=new Observable(s=>{sourceConnections++;s.next({revision:1,value:1});s.complete()});
  const quote$=latestCoherentQuote(input$,()=>{aCalls++;return of(2,99)},()=>{bCalls++;return of(3,99)});
  assert.deepEqual([sourceConnections,aCalls,bCalls],[0,0,0]);
  for(let i=0;i<2;i++){const seen=[];let completed=false;quote$.subscribe({next:v=>seen.push(v),complete:()=>completed=true});assert.deepEqual(seen,[{revision:1,a:2,b:3}]);assert.equal(completed,true)}
  assert.deepEqual([sourceConnections,aCalls,bCalls],[2,2,2]);
});
test('empty role becomes error; explicit cancellation releases both branches without terminal event',()=>{
  const errors=[];latestCoherentQuote(of({revision:1,value:1}),()=>EMPTY,()=>of(3)).subscribe({error:e=>errors.push(e.message)});assert.deepEqual(errors,['Missing role a']);
  let releases=0,terminal=0;const input$=new Subject();const pending=()=>new Observable(()=>()=>{releases++});
  const subscription=latestCoherentQuote(input$,pending,pending).subscribe({complete:()=>terminal++,error:()=>terminal++});
  input$.next({revision:1,value:1});subscription.unsubscribe();assert.equal(releases,2);assert.equal(terminal,0);
});
test('branch error and outer error release active observations',()=>{
  for(const outer of [false,true]){
    let releases=0;const input$=new Subject(), a$=new Subject();const errors=[];
    const sub=latestCoherentQuote(input$,()=>a$,()=>new Observable(()=>()=>releases++)).subscribe({error:e=>errors.push(e.message)});
    input$.next({revision:1,value:1});if(outer)input$.error(new Error('boom'));else a$.error(new Error('boom'));
    assert.deepEqual(errors,['boom']);assert.equal(releases,1);assert.equal(sub.closed,true);
  }
});

import test from 'node:test';
import assert from 'node:assert/strict';
import {Observable, Subject, of, EMPTY, NEVER, scan, share, take, defer, switchMap, throwError} from 'rxjs';
import {TestScheduler} from 'rxjs/testing';
import {sharedSearch} from '../dist-native/workflow.native.js';
import {initialWorkflow,stepWorkflow} from '../dist-native/workflow.js';
const virtual=f=>new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(f);

test('CF03-V01: lazy description and first/last connection with one shared source',()=>{
  let opened=0,released=0;
  const source$=new Observable(()=>{opened++;return ()=>released++});
  const workflow$=sharedSearch(source$,()=>NEVER,3);
  assert.deepEqual([opened,released],[0,0]);
  const a=workflow$.subscribe(),b=workflow$.subscribe();
  assert.deepEqual([opened,released],[1,0]);
  a.unsubscribe();assert.deepEqual([opened,released],[1,0]);
  b.unsubscribe();assert.deepEqual([opened,released],[1,1]);
  const c=workflow$.subscribe();c.unsubscribe();
  assert.deepEqual([opened,released],[2,2]);
});

test('CF03-V02: bursts admit only latest query after silence',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a-b---|'), a=cold('--x|'), b=cold('--y|');
    const workflow=sharedSearch(source,v=>v==='a'?a:b,3);
    expectObservable(workflow).toBe('--------y|');
    expectSubscriptions(source.subscriptions).toBe('^------!');
    expectSubscriptions(a.subscriptions).toBe([]);
    expectSubscriptions(b.subscriptions).toBe('------^--!');
  });
});

test('CF03-V03: live-search output and subscription intervals, old result during pending debounce',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a-----b------|');
    const a=cold('--x--y----|'), b=cold('--z--z--|');
    const workflow=sharedSearch(source,v=>v==='a'?a:b,3);
    expectObservable(workflow).toBe('------x--y--z-----|');
    expectSubscriptions(source.subscriptions).toBe('^-------------!');
    expectSubscriptions(a.subscriptions).toBe('----^-----!');
    expectSubscriptions(b.subscriptions).toBe('----------^-------!');
  });
});

test('CF03-V03 cross-model witness: native timed trace agrees with model and independent literal',()=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  const observed=[],resources=[];
  scheduler.run(({hot,cold})=>{
    const source=hot('-a-----b------|'),a=cold('--x--y----|'),b=cold('--z--z--|');
    sharedSearch(source,v=>v==='a'?a:b,3,scheduler).subscribe({
      next:v=>observed.push([scheduler.frame,'next',v]),
      complete:()=>observed.push([scheduler.frame,'complete'])
    });
    scheduler.flush();
    resources.push(...[source,a,b].map(s=>s.subscriptions.map(x=>[x.subscribedFrame,x.unsubscribedFrame])));
  });
  const events=[
    {at:0,kind:'connect'},{at:1,kind:'source-next',generation:1,query:'a'},
    {at:4,kind:'timer-due',generation:1,token:2},{at:6,kind:'inner-next',generation:1,token:3,value:'x'},
    {at:7,kind:'source-next',generation:1,query:'b'},{at:9,kind:'inner-next',generation:1,token:3,value:'y'},
    {at:10,kind:'timer-due',generation:1,token:4},{at:12,kind:'inner-next',generation:1,token:5,value:'z'},
    {at:14,kind:'source-complete',generation:1},{at:15,kind:'inner-next',generation:1,token:5,value:'z'},
    {at:18,kind:'inner-complete',generation:1,token:5}
  ];
  let state=initialWorkflow(3);const actions=[];
  for(const e of events){const t=stepWorkflow(state,e);state=t.state;actions.push(...t.actions.map(a=>({...a,at:e.at})));}
  const model=actions.filter(a=>['next','complete'].includes(a.kind)).map(a=>a.kind==='next'?[a.at,a.kind,a.value]:[a.at,a.kind]);
  const modelIntervals=[
    [[actions.find(a=>a.kind==='source-open').at,actions.find(a=>a.kind==='source-close').at]],
    ...[3,5].map(token=>[[actions.find(a=>a.kind==='inner-open'&&a.token===token).at,actions.find(a=>a.kind==='inner-close'&&a.token===token).at]])
  ];
  assert.deepEqual(observed,[[6,'next','x'],[9,'next','y'],[12,'next','z'],[18,'complete']]);
  assert.deepEqual(observed,model);
  assert.deepEqual(resources,[[[0,14]],[[4,10]],[[10,18]]]);assert.deepEqual(resources,modelIntervals);
});

test('CF03-V04: completion flushes pending input and waits for inner',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a-|'),a=cold('--x|');
    expectObservable(sharedSearch(source,()=>a,5)).toBe('-----x|');
    expectSubscriptions(source.subscriptions).toBe('^--!');
    expectSubscriptions(a.subscriptions).toBe('---^--!');
  });
});

test('CF03-V05: outer error discards pending query and closes active inner',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a-----b#',undefined,'outer');
    const a=cold('--x-----y|'),b=cold('--z|');
    expectObservable(sharedSearch(source,v=>v==='a'?a:b,3)).toBe('------x-#',undefined,'outer');
    expectSubscriptions(source.subscriptions).toBe('^-------!');
    expectSubscriptions(a.subscriptions).toBe('----^---!');
    expectSubscriptions(b.subscriptions).toBe([]);
  });
});

test('CF03-V05: projection throw and inner error propagate to shared observers and release source',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a----------|');
    const failure=Error('project');
    expectObservable(sharedSearch(source,()=>{throw failure},3)).toBe('----#',undefined,failure);
    expectSubscriptions(source.subscriptions).toBe('^---!');
    const outer=hot('-a-----b-----|'),inner=cold('--#',undefined,'inner');
    expectObservable(sharedSearch(outer,()=>inner,3)).toBe('------#',undefined,'inner');
    expectSubscriptions(outer.subscriptions).toBe('^-----!');
    expectSubscriptions(inner.subscriptions).toBe('----^-!');
  });
});

test('CF03-V06: shared subscribers observe one execution, one departure does not release it',()=>{
  virtual(({cold,expectObservable,expectSubscriptions})=>{
    const source=cold('-a-------b----|'),a=cold('--x----|'),b=cold('--y|');
    const workflow=sharedSearch(source,v=>v==='a'?a:b,2);
    expectObservable(workflow,'^-------!').toBe('-----x');
    expectObservable(workflow,'--^---------!').toBe('-----x');
    expectSubscriptions(source.subscriptions).toBe('^-----------!');
    expectSubscriptions(a.subscriptions).toBe('---^------!');
    expectSubscriptions(b.subscriptions).toBe('-----------^!');
  });
});

test('CF03-V06: no replay for late consumer; distinct memory is shared across inner executions',()=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  scheduler.run(({hot,cold})=>{
    const source=hot('-a-------b-------|'),a=cold('-x-x-y|'),b=cold('-y-z|');
    const workflow=sharedSearch(source,v=>v==='a'?a:b,2,scheduler);
    const first=[],late=[];
    workflow.subscribe({next:v=>first.push([scheduler.frame,v]),complete:()=>first.push([scheduler.frame,'complete'])});
    scheduler.schedule(()=>workflow.subscribe({next:v=>late.push([scheduler.frame,v]),complete:()=>late.push([scheduler.frame,'complete'])}),5);
    scheduler.flush();
    assert.deepEqual(first,[[4,'x'],[8,'y'],[14,'z'],[17,'complete']]);
    assert.deepEqual(late,[[8,'y'],[14,'z'],[17,'complete']]);
    assert.deepEqual(source.subscriptions.map(s=>[s.subscribedFrame,s.unsubscribedFrame]),[[0,17]]);
  });
});

test('CF03-V07: last disconnect cancels pending debounce, next connection starts fresh',()=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  scheduler.run(({cold})=>{
    const source=cold('-a-------|'),inner=cold('-x|');
    const calls=[],observed=[];
    const workflow=sharedSearch(source,q=>{calls.push([scheduler.frame,q]);return inner},3,scheduler);
    const first=workflow.subscribe(v=>observed.push(['first',scheduler.frame,v]));
    scheduler.schedule(()=>first.unsubscribe(),2);
    scheduler.schedule(()=>workflow.subscribe({next:v=>observed.push(['second',scheduler.frame,v]),complete:()=>observed.push(['second',scheduler.frame,'complete'])}),5);
    scheduler.flush();
    assert.deepEqual(calls,[[9,'a']]);
    assert.deepEqual(observed,[['second',10,'x'],['second',14,'complete']]);
    assert.deepEqual(source.subscriptions.map(s=>[s.subscribedFrame,s.unsubscribedFrame]),[[0,2],[5,14]]);
  });
});

test('CF03-V07: default reset after complete/error recreates upstream state and distinct memory',()=>{
  let opens=0;
  const source=defer(()=>{opens++;return of('a')});
  const result=sharedSearch(source,()=>of('x'),3);
  const run=()=>{const values=[];result.subscribe({next:v=>values.push(v),complete:()=>values.push('complete')});return values};
  assert.deepEqual(run(),['x','complete']);assert.deepEqual(run(),['x','complete']);assert.equal(opens,2);
  let attempts=0;
  const failed=sharedSearch(defer(()=>of('a')),()=>++attempts===1?throwError(()=>Error('fail')):of('x'),3);
  const seen=[];
  failed.subscribe({error:e=>seen.push(e.message)});
  failed.subscribe({next:v=>seen.push(v),complete:()=>seen.push('complete')});
  assert.deepEqual(seen,['fail','x','complete']);
});

test('CF03-V08: equal timestamps still have an explicit scheduler delivery order',()=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  const source=new Subject(),calls=[];
  const sub=sharedSearch(source,q=>{calls.push([scheduler.frame,q]);return NEVER},3,scheduler).subscribe();
  // B is scheduled before A creates its timer due at frame 4.
  scheduler.schedule(()=>source.next('a'),1);
  scheduler.schedule(()=>source.next('b'),4);
  scheduler.schedule(()=>sub.unsubscribe(),8);
  scheduler.flush();
  assert.deepEqual(calls,[[7,'b']]);
});

test('CF03-V10: take(0) initialization and reverse cancellation of a connected cascade',()=>{
  let opens=0;const source=defer(()=>{opens++;return of(1,2,3)});
  const values=[];source.pipe(take(0)).subscribe({next:v=>values.push(v),complete:()=>values.push('complete')});
  assert.deepEqual(values,['complete']);assert.equal(opens,0);
  virtual(({cold,expectObservable,expectSubscriptions})=>{
    const x=cold('-a-b-c-|');
    expectObservable(x.pipe(take(2),take(1))).toBe('-(a|)');
    expectSubscriptions(x.subscriptions).toBe('^!');
  });
});

test('CF03-V10: state ownership is per node, not a hot/cold label',()=>{
  const evaluate=before=>{
    const source=new Subject();
    const workflow=before?source.pipe(scan((a,b)=>a+b,0),share()):source.pipe(share(),scan((a,b)=>a+b,0));
    const a=[],b=[];const x=workflow.subscribe(v=>a.push(v));
    source.next(1);const y=workflow.subscribe(v=>b.push(v));source.next(2);
    x.unsubscribe();y.unsubscribe();return [a,b];
  };
  assert.deepEqual(evaluate(true),[[1,3],[3]]);
  assert.deepEqual(evaluate(false),[[1,3],[2]]);
});

test('CF03-V10: reentrant Subject is a counterexample to FIFO broadcast semantics',()=>{
  const subject=new Subject(),trace=[];
  const a=subject.subscribe(v=>{trace.push('A'+v);if(v===1)subject.next(2)});
  const b=subject.subscribe(v=>trace.push('B'+v));
  subject.next(1);a.unsubscribe();b.unsubscribe();
  assert.deepEqual(trace,['A1','A2','B2','B1']);
  assert.notDeepEqual(trace,['A1','B1','A2','B2']);
});

test('CF03-V04/V07: source completion flushes a pending query and supersedes an active inner',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a-----b|'),a=cold('--x-----y|'),b=cold('--z|');
    expectObservable(sharedSearch(source,v=>v==='a'?a:b,3)).toBe('------x---z|');
    expectSubscriptions(source.subscriptions).toBe('^-------!');
    expectSubscriptions(a.subscriptions).toBe('----^---!');
    expectSubscriptions(b.subscriptions).toBe('--------^--!');
  });
});
test('CF03-V05/V06: terminal error is addressed to both overlapping consumers; only one upstream connection',()=>{
  virtual(({hot,cold,expectObservable,expectSubscriptions})=>{
    const source=hot('-a-------|'),inner=cold('--#',undefined,'inner');
    const workflow=sharedSearch(source,()=>inner,3);
    expectObservable(workflow).toBe('------#',undefined,'inner');
    expectObservable(workflow,'--^').toBe('------#',undefined,'inner');
    expectSubscriptions(source.subscriptions).toBe('^-----!');
    expectSubscriptions(inner.subscriptions).toBe('----^-!');
  });
});

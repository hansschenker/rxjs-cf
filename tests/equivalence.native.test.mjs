import test from 'node:test';
import assert from 'node:assert/strict';
import {Subject,EMPTY,NEVER,of,map,filter,delay,take,takeUntil,timer,subscribeOn,observeOn,share,concatMap,concatAll,mergeMap,withLatestFrom,retry} from 'rxjs';
import {TestScheduler} from 'rxjs/testing';
import {compareTraces,projectTrace,compareBehaviorSets} from '../dist-native/equivalence.js';

// Test-only observation adapter. No inferred instrumentation or universal tracer.
// Each fixture declares its named interface; the same scenario and horizon are
// used for each side. Resource IDs are ordinal occurrences per named role.
const capture=(scenario,script,horizon=20)=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  const events=[],resources=[],subscriptions=[];
  scheduler.run(({cold,hot})=>{
    const observe=(source,boundary='view',at=0,until=horizon+1,normalize=v=>({value:v}))=>{
      const start=()=>{
        const sub=source.subscribe({
          next:v=>{if(scheduler.frame<=horizon)events.push({kind:'next',at:scheduler.frame,boundary,...normalize(v)});},
          complete:()=>{if(scheduler.frame<=horizon)events.push({kind:'complete',at:scheduler.frame,boundary});},
          error:e=>{if(scheduler.frame<=horizon)events.push({kind:'error',at:scheduler.frame,boundary,error:e instanceof Error?e.message:String(e)});}
        });
        subscriptions.push(sub);
        scheduler.schedule(()=>sub.unsubscribe(),Math.max(0,until-scheduler.frame));
      };
      if(at===0)start();else scheduler.schedule(start,at);
    };
    const track=(role,source)=>{resources.push({role,source});return source;};
    const effect=(name,value)=>{if(scheduler.frame<=horizon)events.push({kind:'effect',at:scheduler.frame,name,value});};
    script({scheduler,cold,hot,observe,track,effect});
    scheduler.flush();
  });
  const connections=resources.flatMap(({role,source})=>source.subscriptions
    .filter(s=>s.subscribedFrame<=horizon)
    .map((s,i)=>({role,occurrence:i+1,openedAt:s.subscribedFrame,closedAt:s.unsubscribedFrame<=horizon?s.unsubscribedFrame:null})));
  for(const sub of subscriptions)sub.unsubscribe();
  return {scopeId:'cf05-native',scenario,horizon,capturedThrough:'E',completeCapture:true,events,connections};
};
const scope=(scenario,level='E',extra={})=>({id:'cf05-native',scenario,horizon:20,level,...extra});
const cmp=(scenario,level,l,r,extra)=>compareTraces(scope(scenario,level,extra),l,r);
const matches=(scenario,levels,l,r)=>{for(const level of levels)assert.equal(cmp(scenario,level,l,r).kind,'match-in-scope',level);};
const different=(scenario,level,l,r,lane)=>{const c=cmp(scenario,level,l,r);assert.equal(c.kind,'mismatch');assert.equal(c.difference.lane,lane);};
const ns=t=>t.events.filter(e=>e.kind!=='effect').map(e=>e.kind==='next'?[e.at,e.boundary,e.kind,e.value]:e.kind==='error'?[e.at,e.boundary,e.kind,e.error]:[e.at,e.boundary,e.kind]);
const intervals=t=>t.connections.map(c=>[c.role,c.occurrence,c.openedAt,c.closedAt]);

test('CF05-V01: pure map fusion preserves timed observations and named upstream cancellation',()=>{
  const scenario='map-fusion-cancel';
  const run=fused=>capture(scenario,({cold,track,observe})=>{
    const src=track('source',cold('-a-b-c-d-|',{a:1,b:2,c:3,d:4}));
    const flow=fused?src.pipe(map(x=>(x+1)*2)):src.pipe(map(x=>x+1),map(x=>x*2));
    observe(flow.pipe(take(2)));
  });
  const l=run(false),r=run(true);
  assert.deepEqual(ns(l),[[1,'view','next',4],[3,'view','next',6],[3,'view','complete']]);
  assert.deepEqual(intervals(l),[['source',1,0,3]]);matches(scenario,['V','N','L'],l,r);
});
test('CF05-V01: map fusion also preserves a source error in the declared non-reentrant scope',()=>{
  const scenario='map-fusion-error';
  const run=fused=>capture(scenario,({cold,track,observe})=>{
    const src=track('source',cold('-a-#',{a:1},'source-error'));
    observe(fused?src.pipe(map(x=>(x+1)*2)):src.pipe(map(x=>x+1),map(x=>x*2)));
  });
  const l=run(false),r=run(true);
  assert.deepEqual(ns(l),[[1,'view','next',4],[3,'view','error','source-error']]);
  matches(scenario,['V','N','L'],l,r);
});
test('CF05-V02: equal values, different notification times',()=>{
  const scenario='observe-on-delay';
  const run=delayed=>capture(scenario,({cold,track,observe,scheduler})=>{
    const src=track('source',cold('-a-|',{a:1}));
    observe(delayed?src.pipe(observeOn(scheduler,3)):src);
  });
  const l=run(false),r=run(true);matches(scenario,['V'],l,r);different(scenario,'N',l,r,'notifications');
  assert.deepEqual(ns(l),[[1,'view','next',1],[3,'view','complete']]);
  assert.deepEqual(ns(r),[[4,'view','next',1],[6,'view','complete']]);
});
test('CF05-V03: subscribeOn versus observeOn: N equal, L unequal',()=>{
  const scenario='subscription-vs-delivery';
  const run=subscribe=>capture(scenario,({cold,track,observe,scheduler})=>{
    const src=track('source',cold('-x|'));
    observe(src.pipe(subscribe?subscribeOn(scheduler,3):observeOn(scheduler,3)));
  });
  const l=run(true),r=run(false);matches(scenario,['V','N'],l,r);different(scenario,'L',l,r,'connections');
  assert.deepEqual(ns(l),[[4,'view','next','x'],[5,'view','complete']]);
  assert.deepEqual(intervals(l),[['source',1,3,5]]);assert.deepEqual(intervals(r),[['source',1,0,2]]);
});
test('CF05-V04: moving projection across share preserves L but changes callback observations',()=>{
  const scenario='shared-projection';
  const run=before=>capture(scenario,({hot,track,observe,effect})=>{
    const src=track('source',hot('-a-b---|',{a:1,b:2}));
    const project=map(v=>{effect('project',v);return v*2;});
    const flow=before?src.pipe(project,share()):src.pipe(share(),project);
    observe(flow,'A');observe(flow,'B');
  });
  const l=run(true),r=run(false);
  matches(scenario,['V','N','L'],l,r);different(scenario,'E',l,r,'effects');
  assert.deepEqual(ns(l),[[1,'A','next',2],[1,'B','next',2],[3,'A','next',4],[3,'B','next',4],[7,'A','complete'],[7,'B','complete']]);
  assert.deepEqual(l.events.filter(e=>e.kind==='effect').map(e=>e.value),[1,2]);
  assert.deepEqual(r.events.filter(e=>e.kind==='effect').map(e=>e.value),[1,1,2,2]);
  assert.deepEqual(intervals(l),[['source',1,0,7]]);
});
test('CF05-V02/V03: silence, completion and active lifetime are distinct at a finite horizon',()=>{
  const scenario='silence-vs-completion';
  const l=capture(scenario,({cold,track,observe})=>observe(track('source',cold('|'))));
  const r=capture(scenario,({cold,track,observe})=>observe(track('source',cold('----------------------'))));
  matches(scenario,['V'],l,r);different(scenario,'N',l,r,'notifications');
  assert.deepEqual(ns(l),[[0,'view','complete']]);assert.deepEqual(ns(r),[]);
  assert.deepEqual(intervals(l),[['source',1,0,0]]);assert.deepEqual(intervals(r),[['source',1,0,null]]);
});
test('CF05-V05: native causal join: same timed scalar values conceal mixed revisions',()=>{
  const scenario='causal-join';
  const run=stale=>capture(scenario,({hot,observe})=>{
    const src=hot('-a-b---|',{a:{revision:'cart/g1/r1',value:0},b:{revision:'cart/g1/r2',value:0}});
    const tax=src.pipe(map(v=>({revision:v.revision,value:2*v.value})));
    const discount=src.pipe(map(v=>({revision:v.revision,value:3*v.value})));
    observe(tax.pipe(withLatestFrom(stale?discount.pipe(take(1)):discount),map(([a,b])=>({
      value:a.value+b.value,causes:[{role:'tax',revision:a.revision},{role:'discount',revision:b.revision}]
    }))),'view',0,21,x=>x);
  });
  const l=run(false),r=run(true);matches(scenario,['V','N'],l,r);
  assert.deepEqual(ns(l),[[1,'view','next',0],[3,'view','next',0],[7,'view','complete']]);
  const causal={boundary:'view',roles:['tax','discount']};
  assert.equal(cmp(scenario,'N',l,r,{causal}).kind,'mismatch');
  assert.deepEqual(l.events[1].causes.map(c=>c.revision),['cart/g1/r2','cart/g1/r2']);
  assert.deepEqual(r.events[1].causes.map(c=>c.revision),['cart/g1/r2','cart/g1/r1']);
});
test('CF05-V09: same external stimulus, reentrant versus deferred broadcast gives different addressed order',()=>{
  const scenario='nested-vs-scheduled-broadcast';
  const run=deferred=>capture(scenario,({scheduler,observe})=>{
    const source=new Subject();
    // A trigger observer registered between A and B causes a second emission.
    // The comparison boundary is the two addressed output streams.
    const a=source.pipe(map(v=>v));
    observe(a,'A');
    const trigger=source.subscribe(v=>{if(v===1){if(deferred)scheduler.schedule(()=>source.next(2),0);else source.next(2);}});
    observe(source,'B');
    scheduler.schedule(()=>source.next(1),1);
    scheduler.schedule(()=>{source.complete();trigger.unsubscribe();},2);
  });
  const l=run(false),r=run(true);different(scenario,'V',l,r,'notifications');
  assert.deepEqual(ns(l),[[1,'A','next',1],[1,'A','next',2],[1,'B','next',2],[1,'B','next',1],[2,'A','complete'],[2,'B','complete']]);
  assert.deepEqual(ns(r),[[1,'A','next',1],[1,'B','next',1],[1,'A','next',2],[1,'B','next',2],[2,'A','complete'],[2,'B','complete']]);
});
test('CF05-V10: standalone V agreement is not substitutability under a temporal context',()=>{
  const run=(scenario,delayed,context)=>capture(scenario,({scheduler,observe})=>{
    const p=delayed?of(1).pipe(delay(3,scheduler)):of(1);
    observe(context?p.pipe(takeUntil(timer(2,scheduler))):p);
  });
  const standalone='standalone',context='take-until-context';
  matches(standalone,['V'],run(standalone,false,false),run(standalone,true,false));
  different(standalone,'N',run(standalone,false,false),run(standalone,true,false),'notifications');
  const l=run(context,false,true),r=run(context,true,true);
  different(context,'V',l,r,'notifications');
  assert.deepEqual(ns(l),[[0,'view','next',1],[0,'view','complete']]);
  assert.deepEqual(ns(r),[[2,'view','complete']]);
});
test('CF05-V01/V04: concatMap and capacity-one merge preserve named effects and lifetimes',()=>{
  const scenario='concat-specialization';
  const run=merge=>capture(scenario,({cold,track,observe,effect})=>{
    const src=track('source',cold('-a-b---|'));
    const a=track('inner-a',cold('--x--|')),b=track('inner-b',cold('--y--|'));
    const project=v=>{effect('project',v);return v==='a'?a:b;};
    observe(src.pipe(merge?mergeMap(project,1):concatMap(project)));
  });
  const l=run(false),r=run(true);matches(scenario,['V','N','L','E'],l,r);
  assert.deepEqual(ns(l),[[3,'view','next','x'],[8,'view','next','y'],[11,'view','complete']]);
  assert.deepEqual(intervals(l),[['source',1,0,7],['inner-a',1,1,6],['inner-b',1,6,11]]);
  assert.deepEqual(l.events.filter(e=>e.kind==='effect').map(e=>[e.at,e.value]),[[1,'a'],[6,'b']]);
});
test('CF05-V04: eager projection plus concatAll is not callback-equivalent to concatMap',()=>{
  const scenario='eager-vs-admission';
  const run=eager=>capture(scenario,({cold,track,observe,effect})=>{
    const src=track('source',cold('-a-b---|'));
    const a=track('inner-a',cold('--x--|')),b=track('inner-b',cold('--y--|'));
    const project=v=>{effect('project',v);return v==='a'?a:b;};
    observe(eager?src.pipe(map(project),concatAll()):src.pipe(concatMap(project)));
  });
  const l=run(false),r=run(true);matches(scenario,['V','N','L'],l,r);different(scenario,'E',l,r,'effects');
  assert.deepEqual(l.events.filter(e=>e.kind==='effect').map(e=>[e.at,e.value]),[[1,'a'],[6,'b']]);
  assert.deepEqual(r.events.filter(e=>e.kind==='effect').map(e=>[e.at,e.value]),[[1,'a'],[3,'b']]);
});
test('CF05-V03/V07: retry budget differences persist even when no next values are produced',()=>{
  const scenario='retry-budget';
  const run=count=>capture(scenario,({cold,track,observe})=>observe(track('source',cold('--#',undefined,'fail')).pipe(retry(count))));
  const l=run(1),r=run(2);matches(scenario,['V'],l,r);different(scenario,'N',l,r,'notifications');
  assert.deepEqual(ns(l),[[4,'view','error','fail']]);assert.deepEqual(ns(r),[[6,'view','error','fail']]);
  assert.deepEqual(intervals(l),[['source',1,0,2],['source',2,2,4]]);
  assert.deepEqual(intervals(r),[['source',1,0,2],['source',2,2,4],['source',3,4,6]]);
  assert.equal(compareBehaviorSets(scope(scenario,'V'),[l],[r]).relation,'equal');
  assert.equal(compareBehaviorSets(scope(scenario,'N'),[l],[r]).relation,'incomparable');
});

test('CF05-V06/V07: agreement through a finite horizon does not establish later progress',()=>{
  const scenario='finite-horizon-progress';
  const run=(emits,horizon)=>capture(scenario,({scheduler,observe})=>{
    observe(emits?timer(30,scheduler):NEVER,'view',0,horizon+1);
  },horizon);
  const early={...scope(scenario,'N'),horizon:20};
  const late={...scope(scenario,'N'),horizon:40};
  const p=run(true,20),q=run(false,20);
  assert.deepEqual(ns(p),[]);assert.deepEqual(ns(q),[]);
  assert.equal(compareTraces(early,p,q).kind,'match-in-scope');
  assert.equal(compareBehaviorSets(early,[p],[q]).relation,'equal');
  const r=run(true,40),s=run(false,40);
  assert.deepEqual(ns(r),[[30,'view','next',0],[30,'view','complete']]);assert.deepEqual(ns(s),[]);
  assert.equal(compareTraces(late,r,s).kind,'mismatch');
  assert.equal(compareBehaviorSets(late,[r],[s]).relation,'incomparable');
  assert.equal(compareTraces(late,p,q).kind,'inconclusive');
});

import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {NEVER,concatMap,debounceTime,distinctUntilChanged,map,retry,share,shareReplay,switchMap,timer} from 'rxjs';
import {TestScheduler} from 'rxjs/testing';
import {sharedSearch} from '../dist-native/workflow.native.js';
import {latestCoherentQuote} from '../dist-native/rxjs-examples.js';
import {verifySuite} from '../dist-native/correctness.js';
const contract=JSON.parse(readFileSync(new URL('../examples/CF-06-suite.json',import.meta.url),'utf8'));

/** Test-only recorder for the selected named fixture interface.
 * Capture assertions and assumption refs are justified by these fixed scripts;
 * production evidence would require independent instrumentation and review.
 */
const capture=(s,script)=>{
  const scheduler=new TestScheduler((a,b)=>assert.deepEqual(a,b));
  const events=[],resources=[],subscriptions=[];
  const horizon=s.scope.horizon;
  scheduler.run(({hot,cold})=>{
    const emit=e=>{if(e.at<=horizon)events.push(e);};
    const effect=(name,value)=>emit({kind:'effect',at:scheduler.frame,name,value});
    const external=(at,name,value)=>scheduler.schedule(()=>effect(name,value),at);
    const track=(role,source)=>{resources.push({role,source});return source;};
    const observe=(source,boundary='view',start=0,until=horizon+1,normalize=v=>({value:v}))=>{
      const connect=()=>{
        const sub=source.subscribe({
          next:v=>emit({kind:'next',at:scheduler.frame,boundary,...normalize(v)}),
          complete:()=>emit({kind:'complete',at:scheduler.frame,boundary}),
          error:e=>emit({kind:'error',at:scheduler.frame,boundary,error:e instanceof Error?e.message:String(e)})
        });
        subscriptions.push(sub);
        scheduler.schedule(()=>sub.unsubscribe(),Math.max(0,until-scheduler.frame));
      };
      if(start===0)connect();else scheduler.schedule(connect,start);
    };
    script({scheduler,hot,cold,effect,external,track,observe});
    scheduler.flush();
  });
  const connections=resources.flatMap(({role,source})=>source.subscriptions
    .filter(s=>s.subscribedFrame<=horizon)
    .map((sub,i)=>({role,occurrence:i+1,openedAt:sub.subscribedFrame,closedAt:sub.unsubscribedFrame<=horizon?sub.unsubscribedFrame:null})));
  for(const s of subscriptions)s.unsubscribe();
  return {scopeId:s.scope.id,scenario:s.id,horizon,capturedThrough:'E',completeCapture:true,events,connections};
};
const caseById=id=>contract.cases.find(c=>c.id===id);
const runCase=(id,variant='baseline')=>{
  const s=caseById(id);
  return capture(s,({scheduler,hot,cold,effect,external,track,observe})=>{
    if(id==='search-admission'){
      const source=track('source',hot('-a-----b------|'));
      const a=track('inner-a',cold('--x--y----|')),b=track('inner-b',cold('--z--z--|'));
      external(1,'query','a');external(7,'query','b');
      const project=q=>{effect('project',q);return q==='a'?a:b;};
      const flow=variant==='queue'
        ?source.pipe(debounceTime(3,scheduler),concatMap(project),distinctUntilChanged(),share())
        :sharedSearch(source,project,3,scheduler);
      observe(flow);
    }else if(id==='shared-cancellation'){
      const source=track('source',cold('-a-------b----|'));
      const a=track('inner-a',cold('--x----|')),b=track('inner-b',cold('--y|'));
      const project=q=>{effect('project',q);return q==='a'?a:b;};
      const unshared=source.pipe(debounceTime(2,scheduler),switchMap(project),distinctUntilChanged());
      const flow=variant==='unshared'?unshared
        :variant==='replay'?unshared.pipe(shareReplay({bufferSize:1,refCount:true}))
        :sharedSearch(source,project,2,scheduler);
      observe(flow,'A',0,8);observe(flow,'B',2,12);
      // C joins after x. H01 permits only the two original deliveries at frame 5.
      observe(flow,'C',6,7);
    }else if(id==='coherent-quote'){
      const r1='cart/g1/r1',r2='cart/g1/r2';
      const source=track('source',hot('-a---b---|',{a:{revision:1,value:0},b:{revision:2,value:0}}));
      const a1=track('tax-1',cold('--a|',{a:{revision:r1,value:0}}));
      const b1=track('discount-1',cold('------b|',{b:{revision:r1,value:0}}));
      const a2=track('tax-2',cold('-a|',{a:{revision:r2,value:0}}));
      const b2=track('discount-2',cold('---b|',{b:{revision:r2,value:0}}));
      const cached={revision:r1,value:0};
      external(1,'revision',1);external(5,'revision',2);
      const quote=latestCoherentQuote(source,x=>x.revision===1?a1:a2,x=>x.revision===1?b1:
        variant==='stale-cache'?b2.pipe(map(()=>cached)):b2);
      observe(quote,'quote',0,s.scope.horizon+1,x=>({
        value:x.a.value+x.b.value,
        causes:[{role:'tax',revision:x.a.revision},{role:'discount',revision:x.b.revision}]
      }));
    }else if(id==='retry-budget'){
      const source=track('source',cold('--#',undefined,'fail'));
      observe(source.pipe(retry(variant==='extra-retry'?2:1)));
    }else if(id==='bounded-progress'){
      effect('begin','request');
      observe(variant==='silent'?NEVER:timer(variant==='late'?4:3,scheduler));
    }else throw Error('Unsupported fixture '+id);
  });
};
const bundle=(candidate,changes={})=>({
  contractId:contract.id,candidate,
  records:contract.cases.map(s=>({
    caseId:s.id,ref:'fixture:'+s.id+':'+candidate,
    assumptions:s.assumptions.map(id=>({id,status:'confirmed',ref:'fixture-reviewed:'+s.id+':'+id})),
    trace:runCase(s.id,changes[s.id]??'baseline')
  }))
});
const run=(changes={})=>{
  const candidate='native:'+JSON.stringify(changes);
  return verifySuite(contract,candidate,bundle(candidate,changes));
};
const finding=(r,id)=>r.cases.flatMap(c=>c.results).find(o=>o.id===id);
const nexts=t=>t.events.filter(e=>e.kind==='next').map(e=>[e.at,e.boundary,e.value]);

test('CF06-V01/V10: five native scenarios satisfy the independently authored suite with 36 obligations',()=>{
  const r=run();
  assert.equal(r.kind,'passed-declared-checks',JSON.stringify(r));
  assert.deepEqual(r.coverage,{requiredCases:5,passedCases:5,requiredObligations:36,passedObligations:36});
  assert.equal(new Set(r.cases.flatMap(c=>c.results.map(o=>o.rule))).size,10);
  console.log('CF-06 native reference suite: '+r.coverage.passedCases+' cases, '+r.coverage.passedObligations+' obligations');
});
test('CF06-V02/V06: wrong queue policy changes timing, cancellation and response',()=>{
  const r=run({'search-admission':'queue'});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'S01').status,'failed');
  assert.equal(finding(r,'S02').status,'failed');assert.equal(finding(r,'S06').status,'failed');
  assert.deepEqual(nexts(runCase('search-admission')),[[6,'view','x'],[9,'view','y'],[12,'view','z']]);
  assert.deepEqual(nexts(runCase('search-admission','queue')),[[6,'view','x'],[9,'view','y'],[16,'view','z']]);
});
test('CF06-V06: forgetting explicit sharing is rejected by connection and effect obligations',()=>{
  const r=run({'shared-cancellation':'unshared'});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'H06').status,'failed');
  assert.equal(finding(r,'H09').status,'failed');assert.equal(finding(r,'H12').status,'failed');
  const actual=runCase('shared-cancellation','unshared').connections.filter(c=>c.role==='source');
  assert.deepEqual(actual.map(c=>[c.openedAt,c.closedAt]),[[0,8],[2,12],[6,7]]);
});
test('CF06-V02/V06: late replay violates H01 even when every connection interval matches',()=>{
  const baseline=runCase('shared-cancellation');
  const replay=runCase('shared-cancellation','replay');
  assert.deepEqual(nexts(baseline),[[5,'A','x'],[5,'B','x']]);
  assert.deepEqual(nexts(replay),[[5,'A','x'],[5,'B','x'],[6,'C','x']]);
  assert.deepEqual(replay.connections,baseline.connections);
  const report=run({'shared-cancellation':'replay'});
  assert.equal(report.kind,'rejected');
  assert.deepEqual(report.cases.flatMap(c=>c.results).filter(r=>r.status!=='passed').map(r=>r.id),['H01']);
});
test('CF06-V05: wrong cached causal role rejected even with identical scalar values and times',()=>{
  const r=run({'coherent-quote':'stale-cache'});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'Q01').status,'failed');
  assert.equal(finding(r,'Q02').status,'failed');assert.equal(finding(r,'Q03').status,'passed');
  assert.deepEqual(nexts(runCase('coherent-quote')),nexts(runCase('coherent-quote','stale-cache')));
  assert.deepEqual(finding(r,'Q01').witness.causes.map(c=>c.revision),['cart/g1/r2','cart/g1/r1']);
});
test('CF06-V06: extra feedback attempt rejected without any difference in next values',()=>{
  const r=run({'retry-budget':'extra-retry'});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'R01').status,'passed');
  assert.equal(finding(r,'R02').status,'failed');assert.equal(finding(r,'R03').status,'failed');
  assert.deepEqual(nexts(runCase('retry-budget')),[]);
  assert.deepEqual(nexts(runCase('retry-budget','extra-retry')),[]);
});
test('CF06-V03: silent native workflow cannot satisfy an observed bounded response requirement',()=>{
  const r=run({'bounded-progress':'silent'});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'P01').status,'failed');
  assert.equal(finding(r,'P02').status,'failed');
  assert.deepEqual(runCase('bounded-progress','silent').events,[{kind:'effect',at:0,name:'begin',value:'request'}]);
});
test('CF06-V03: eventually responding after deadline is not the required response',()=>{
  const r=run({'bounded-progress':'late'});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'P01').status,'failed');
  assert.equal(finding(r,'P02').status,'passed');
  assert.deepEqual(nexts(runCase('bounded-progress','late')),[[4,'view',0]]);
});
test('CF06-V04/V07/V08: missing native case, incomplete capture or unverified assumption is inconclusive',()=>{
  const candidate='native:baseline';const e=bundle(candidate);
  const missing={...e,records:e.records.filter(c=>c.caseId!=='bounded-progress')};
  assert.equal(verifySuite(contract,candidate,missing).kind,'inconclusive');
  const changed=f=>({...e,records:e.records.map(c=>c.caseId==='bounded-progress'?f(c):c)});
  assert.equal(verifySuite(contract,candidate,changed(c=>({...c,trace:{...c.trace,completeCapture:false}}))).kind,'inconclusive');
  assert.equal(verifySuite(contract,candidate,changed(c=>({...c,trace:{...c.trace,horizon:2}}))).kind,'inconclusive');
  assert.equal(verifySuite(contract,candidate,changed(c=>({...c,assumptions:c.assumptions.map(a=>({...a,status:'unknown'}))}))).kind,'inconclusive');
  const noTrigger=changed(c=>({...c,trace:{...c.trace,events:c.trace.events.filter(e=>e.kind!=='effect')}}));
  const r=verifySuite(contract,candidate,noTrigger);
  assert.equal(r.kind,'inconclusive');assert.equal(finding(r,'P01').status,'inconclusive');assert.equal(finding(r,'P02').status,'passed');
});
test('CF06-V08/V10: admissible failing evidence rejects even when a different case was not run',()=>{
  const candidate='native:queue';const e=bundle(candidate,{'search-admission':'queue'});
  const r=verifySuite(contract,candidate,{...e,records:e.records.filter(c=>c.caseId!=='bounded-progress')});
  assert.equal(r.kind,'rejected');assert.equal(finding(r,'S01').status,'failed');assert.equal(finding(r,'P01').status,'inconclusive');
});

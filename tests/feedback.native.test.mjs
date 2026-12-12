import test from 'node:test';
import assert from 'node:assert/strict';
import {EMPTY, NEVER, Observable, Subject, concat, defer, expand, of, repeat, retry, share, take, throwError} from 'rxjs';
import {TestScheduler} from 'rxjs/testing';
import {thermalSimulation,subscriptionFeedback} from '../dist-native/feedback.native.js';
import {initialThermal,stepThermal,initialFeedback,stepFeedback} from '../dist-native/feedback.js';
const virtual=f=>new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(f);
const temperatures=frames=>frames.map(f=>f.temperature);
const collect=source=>{
  const values=[];let terminal='none';
  source.subscribe({next:v=>values.push(v),complete:()=>terminal='complete',error:e=>terminal='error:'+e.message});
  return {values,terminal};
};
const sequences=function*(length,prefix=[]){yield prefix;if(length>0)for(const w of [-1,0,1])yield* sequences(length-1,[...prefix,w]);};

test('CF04-V02: native sampled recurrence emits one frame per input, no implicit initial value',()=>{
  const r=collect(thermalSimulation(of(0,0,0,0,0,0),18));
  assert.deepEqual(temperatures(r.values),[20,22,20,18,20,22]);
  assert.deepEqual(r.values.map(x=>x.command),['on','on','off','off','on','on']);
  assert.equal(r.terminal,'complete');
  assert.deepEqual(collect(thermalSimulation(EMPTY,18)),{values:[],terminal:'complete'});
});
test('CF04-V02: clock comes from source; virtual-time cancellation releases upstream',()=>{
  virtual(({cold,expectObservable,expectSubscriptions})=>{
    const disturbances=cold('-a-b-c-d-e-|',{a:0,b:0,c:0,d:0,e:0});
    const simulation=thermalSimulation(disturbances,18);
    const a={sample:1,temperature:20,command:'on',applied:'on'};
    const b={sample:2,temperature:22,command:'on',applied:'on'};
    const c={sample:3,temperature:20,command:'off',applied:'off'};
    expectObservable(simulation,'^-----!').toBe('-a-b-c',{a,b,c});
    expectSubscriptions(disturbances.subscriptions).toBe('^-----!');
  });
});
test('CF04-V02: independent connections, fresh recurrence and explicit sharing boundary',()=>{
  let opens=0,closes=0;
  const source=new Observable(s=>{opens++;s.next(0);s.complete();return ()=>closes++});
  const cold=thermalSimulation(source,18);
  assert.deepEqual([opens,closes],[0,0]);
  assert.deepEqual(temperatures(collect(cold).values),[20]);
  assert.deepEqual(temperatures(collect(cold).values),[20]);
  assert.deepEqual([opens,closes],[2,2]);
  const run=sharing=>{
    const ticks=new Subject();
    const independent=thermalSimulation(ticks,18);
    const flow=sharing?independent.pipe(share()):independent;
    const a=[],b=[];const x=flow.subscribe(v=>a.push(v.temperature));
    ticks.next(0);const y=flow.subscribe(v=>b.push(v.temperature));ticks.next(0);
    x.unsubscribe();y.unsubscribe();return [a,b];
  };
  assert.deepEqual(run(false),[[20,22],[20]]);
  assert.deepEqual(run(true),[[20,22],[22]]);
});
test('CF04-V03/V04: native recurrence wiring agrees with reference on finite sample words',()=>{
  let cases=0;
  for(const word of sequences(4))for(const x of [17,20,23])for(const mode of ['on','off'])for(const lag of [0,1]){
    let s=initialThermal(x,mode);const expected=[];
    for(const w of word){s=stepThermal(s,w,lag);expected.push(s);}
    assert.deepEqual(collect(thermalSimulation(of(...word),x,mode,lag)),{values:expected,terminal:'complete'});
    cases++;
  }
  assert.equal(cases,1452);
  console.log('CF-04 recurrence wiring cases: '+cases);
});
test('CF04-V04: a command is not its applied effect; lag violates zero-lag invariant',()=>{
  const r=collect(thermalSimulation(of(0,0),20,'on',1));
  assert.deepEqual(r.values,[
    {sample:1,temperature:22,command:'on',applied:'on'},
    {sample:2,temperature:24,command:'off',applied:'on'}
  ]);
});
test('CF04-V05: retry count means additional attempts; prior values are not rolled back',()=>{
  let attempts=0;
  const source=defer(()=>{const n=++attempts;return concat(of(n),throwError(()=>Error('failure '+n)))});
  const flow=subscriptionFeedback(source,{kind:'retry',count:2});
  assert.equal(attempts,0);
  assert.deepEqual(collect(flow),{values:[1,2,3],terminal:'error:failure 3'});
  assert.equal(attempts,3);
  assert.deepEqual(collect(subscriptionFeedback(of('ok'),{kind:'retry',count:4})),{values:['ok'],terminal:'complete'});
});
test('CF04-V06: repeat count means total subscriptions; error is not a repeat trigger',()=>{
  let attempts=0;const source=defer(()=>of(++attempts));
  assert.deepEqual(collect(subscriptionFeedback(source,{kind:'repeat',count:0})),{values:[],terminal:'complete'});
  assert.equal(attempts,0);
  assert.deepEqual(collect(subscriptionFeedback(source,{kind:'repeat',count:2})),{values:[1,2],terminal:'complete'});
  assert.equal(attempts,2);
  assert.deepEqual(collect(subscriptionFeedback(throwError(()=>Error('failure')),{kind:'repeat',count:3})),{values:[],terminal:'error:failure'});
  let opens=0;
  const failed=defer(()=>{opens++;return throwError(()=>Error('failure'))});
  assert.deepEqual(collect(subscriptionFeedback(failed,{kind:'retry',count:0})),{values:[],terminal:'error:failure'});
  assert.equal(opens,1);
});
test('CF04-V07: downstream cancellation prevents further feedback and releases observation',()=>{
  for(const kind of ['retry','repeat']){
    let opens=0,closes=0;
    const source=new Observable(s=>{
      opens++;s.next(1);
      if(!s.closed){if(kind==='retry')s.error(Error('late'));else s.complete();}
      return ()=>closes++;
    });
    assert.deepEqual(collect(subscriptionFeedback(source,{kind,count:3}).pipe(take(1))),{values:[1],terminal:'complete'});
    assert.deepEqual([opens,closes],[1,1]);
  }
});
test('CF04-V08: native numeric reconnect traces agree with model and scripted outcomes',()=>{
  let cases=0;
  for(const kind of ['retry','repeat'])for(let count=0;count<=3;count++)for(let mask=0;mask<16;mask++){
    const policy={kind,count};
    let attempts=0;const source=defer(()=>{
      const index=attempts++;const value=index+1;
      return concat(of(value),(mask&(1<<index))?throwError(()=>Error('failure')):EMPTY);
    });
    const actual=collect(subscriptionFeedback(source,policy));
    let s=initialFeedback(policy);
    let t=stepFeedback(s,{kind:'connect'});s=t.state;const actions=[...t.actions];
    while(s.active!==null){
      const token=s.active;
      t=stepFeedback(s,{kind:'next',token,value:token});s=t.state;actions.push(...t.actions);
      t=stepFeedback(s,(mask&(1<<(token-1)))?{kind:'error',token,error:'failure'}:{kind:'complete',token});
      s=t.state;actions.push(...t.actions);
    }
    const model={values:actions.filter(a=>a.kind==='next').map(a=>a.value),terminal:actions.at(-1).kind==='error'?'error:failure':'complete'};
    // Independent count/terminal oracle: stop on the non-reconnect terminal or budget exhaustion.
    const limit=kind==='retry'?count+1:count;
    const values=[];let terminal='complete';
    for(let i=0;i<limit;i++){
      values.push(i+1);const failure=Boolean(mask&(1<<i));
      terminal=failure?'error:failure':'complete';
      if(kind==='retry'?!failure:failure)break;
    }
    assert.deepEqual(actual,{values,terminal});assert.deepEqual(actual,model);
    assert.equal(attempts,values.length);assert.equal(attempts,s.attempts);
    cases++;
  }
  assert.equal(cases,128);
  console.log('CF-04 native subscription feedback cases: '+cases);
});
test('CF04-V09: delayed retry has a pending reconnect obligation and cancellation clears it',()=>{
  virtual(({cold,expectObservable,expectSubscriptions})=>{
    const source=cold('-a-#',undefined,'failure');
    const flow=source.pipe(retry({count:1,delay:3}));
    expectObservable(flow).toBe('-a-----a-#',undefined,'failure');
    expectSubscriptions(source.subscriptions).toBe(['^--!','------^--!']);
    const other=cold('-a-#',undefined,'failure');
    expectObservable(other.pipe(retry({count:1,delay:3})),'^----!').toBe('-a');
    expectSubscriptions(other.subscriptions).toBe('^--!');
  });
});
test('CF04-V09: delay notifier completion and error are different from a retry trigger',()=>{
  let attempts=0;
  const source=defer(()=>{attempts++;return throwError(()=>Error('source'))});
  assert.deepEqual(collect(source.pipe(retry({count:2,delay:()=>EMPTY}))),{values:[],terminal:'complete'});
  assert.deepEqual(collect(source.pipe(retry({count:2,delay:()=>throwError(()=>Error('notifier'))}))),{values:[],terminal:'error:notifier'});
  assert.equal(attempts,2);
});
test('CF04-V10: value expansion is recurrence through admission, finite witness and explicit prefix lifetime',()=>{
  const finite=of(1).pipe(expand(n=>n<4?of(n+1):EMPTY));
  assert.deepEqual(collect(finite),{values:[1,2,3,4],terminal:'complete'});
  const bounded=of(1).pipe(expand(n=>of(n+1)),take(4));
  assert.deepEqual(collect(bounded),{values:[1,2,3,4],terminal:'complete'});
  const unexpanded=of(1).pipe(expand(()=>NEVER),take(1));
  assert.deepEqual(collect(unexpanded),{values:[1],terminal:'complete'});
});

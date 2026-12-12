import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {band,initialThermal,decideHeating,stepThermal,inBand,distanceToBand,initialFeedback,stepFeedback} from '../dist/feedback.js';

const thermal=(temperature,mode,disturbances,lag=0)=>{
  let state=initialThermal(temperature,mode);const seen=[];
  for(const w of disturbances){state=stepThermal(state,w,lag);seen.push(state);}
  return seen;
};
const summary=frames=>frames.map(s=>[s.temperature,s.command,s.applied]);
const run=(policy,events)=>{
  let state=initialFeedback(policy);const actions=[];
  for(const e of events){const t=stepFeedback(state,e);state=t.state;actions.push(...t.actions);}
  return {state,actions};
};
const connect={kind:'connect'},cancel={kind:'cancel'};
const next=(token,value)=>({kind:'next',token,value});
const error=(token,error='fail')=>({kind:'error',token,error});
const complete=token=>({kind:'complete',token});

test('CF04-V01: hysteresis threshold decisions and interior memory',()=>{
  assert.deepEqual([18,19,20,21,22].map(x=>decideHeating(x,'off')),['on','on','off','off','off']);
  assert.deepEqual([18,19,20,21,22].map(x=>decideHeating(x,'on')),['on','on','on','off','off']);
  assert.equal(decideHeating(20,'on'),'on');assert.equal(decideHeating(20,'off'),'off');
});
test('CF04-V02: independent literal sampled trace, command, application and next measurement',()=>{
  const init=initialThermal(18);
  const frames=thermal(18,'off',[0,0,0,0,0,0]);
  assert.deepEqual(summary(frames),[[20,'on','on'],[22,'on','on'],[20,'off','off'],[18,'off','off'],[20,'on','on'],[22,'on','on']]);
  assert.deepEqual(frames.map(s=>s.sample),[1,2,3,4,5,6]);
  assert.deepEqual(init,{sample:0,temperature:18,command:'off',applied:'off'});
});
test('CF04-V03: exhaustive one-step forward invariance in the integer band',()=>{
  let cases=0;
  for(let x=17;x<=23;x++)for(const mode of ['on','off'])for(const w of [-1,0,1]){
    const a=stepThermal(initialThermal(x,mode),w);
    assert.ok(a.temperature>=17&&a.temperature<=23);
    assert.equal(a.applied,a.command);
    assert.equal(a.temperature-x,(a.applied==='on'?2:-2)+w);
    cases++;
  }
  assert.equal(cases,42);
  console.log('CF-04 invariant transition cases: '+cases);
});
test('CF04-V03: disturbance-independent recovery bound for finite starting domain',()=>{
  let transitions=0,starts=0;
  for(let x=-10;x<=50;x++)if(x<17||x>23)for(const mode of ['on','off']){
    starts++;
    const bound=Math.max(17-x,0,x-23);
    let frontier=[initialThermal(x,mode)];
    for(let k=0;k<bound;k++){
      const unique=new Map();
      for(const s of frontier)for(const w of [-1,0,1]){
        const t=stepThermal(s,w);transitions++;
        const oldDistance=Math.max(17-s.temperature,0,s.temperature-23);
        const newDistance=Math.max(17-t.temperature,0,t.temperature-23);
        assert.ok(newDistance<=Math.max(oldDistance-1,0));
        unique.set(t.temperature+':'+t.command,t);
      }
      frontier=[...unique.values()];
    }
    assert.ok(frontier.every(t=>t.temperature>=17&&t.temperature<=23));
  }
  assert.equal(starts,108);
  console.log('CF-04 recovery: '+starts+' initial states, '+transitions+' frontier transitions');
});
test('CF04-V04: one-sample actuation lag is a counterexample to the zero-lag invariant',()=>{
  const noLag=thermal(20,'on',[0,0],0);
  const lag=thermal(20,'on',[0,0],1);
  assert.deepEqual(summary(noLag),[[22,'on','on'],[20,'off','off']]);
  assert.deepEqual(summary(lag),[[22,'on','on'],[24,'off','on']]);
  assert.ok(!inBand(lag.at(-1).temperature));assert.equal(distanceToBand(24),1);
});
test('CF04-V01/V04: reject unsupported input domain rather than silently clamp',()=>{
  for(const v of [NaN,Infinity,19.5])assert.throws(()=>initialThermal(v),RangeError);
  assert.throws(()=>initialThermal(20,'invalid'),RangeError);
  assert.throws(()=>stepThermal(initialThermal(20),2),RangeError);
  assert.throws(()=>stepThermal(initialThermal(20),0,2),RangeError);
  assert.throws(()=>initialFeedback({kind:'retry',count:-1}),RangeError);
  assert.throws(()=>initialFeedback({kind:'repeat',count:Infinity}),RangeError);
  assert.throws(()=>initialFeedback({kind:'retry',count:Number.MAX_SAFE_INTEGER}),RangeError);
});
test('CF04-V05: retry budget means additional subscriptions; previous values survive errors',()=>{
  const r=run({kind:'retry',count:2},[connect,next(1,'a'),error(1),next(2,'b'),error(2),next(3,'c'),error(3,'last')]);
  assert.deepEqual(r.actions,[{kind:'open',token:1},next(1,'a'),{kind:'close',token:1},{kind:'open',token:2},next(2,'b'),{kind:'close',token:2},{kind:'open',token:3},next(3,'c'),{kind:'close',token:3},{kind:'error',error:'last'}]);
  assert.equal(r.state.phase,'closed');assert.equal(r.state.attempts,3);
  assert.deepEqual(run({kind:'retry',count:2},[connect,complete(1)]).actions,[{kind:'open',token:1},{kind:'close',token:1},{kind:'complete'}]);
});
test('CF04-V06: repeat budget means total subscriptions; only successful completion reconnects',()=>{
  assert.deepEqual(run({kind:'repeat',count:2},[connect,next(1,1),complete(1),next(2,2),complete(2)]).actions,
    [{kind:'open',token:1},next(1,1),{kind:'close',token:1},{kind:'open',token:2},next(2,2),{kind:'close',token:2},{kind:'complete'}]);
  assert.deepEqual(run({kind:'repeat',count:3},[connect,error(1)]).actions,[{kind:'open',token:1},{kind:'close',token:1},{kind:'error',error:'fail'}]);
});
test('CF04-V06: zero counts have different initialization behavior',()=>{
  assert.deepEqual(run({kind:'retry',count:0},[connect,error(1)]).actions,[{kind:'open',token:1},{kind:'close',token:1},{kind:'error',error:'fail'}]);
  const r=run({kind:'repeat',count:0},[connect,next(1,1),complete(1)]);
  assert.deepEqual(r.actions,[{kind:'complete'}]);assert.equal(r.state.attempts,0);
});
test('CF04-V07: cancellation and stale occurrences cannot reopen or publish',()=>{
  const r=run({kind:'retry',count:2},[connect,error(1),next(1,'old'),error(1),complete(1),next(2,'fresh'),cancel,error(2),connect]);
  assert.deepEqual(r.actions,[{kind:'open',token:1},{kind:'close',token:1},{kind:'open',token:2},next(2,'fresh'),{kind:'close',token:2}]);
  assert.equal(r.state.phase,'closed');assert.equal(r.state.active,null);
});
test('CF04-V08: bounded subscription feedback exploration with resource ledger',()=>{
  let prefixes=0,transitions=0;
  const explore=(s,depth)=>{
    prefixes++;if(depth===0)return;
    const events=[connect,cancel,next(0,'old'),error(0),complete(0)];
    if(s.active!==null)events.push(next(s.active,'x'),error(s.active),complete(s.active));
    for(const e of events){
      const t=stepFeedback(s,e);transitions++;
      let active=s.active,attempts=s.attempts,terminal=false;
      for(const a of t.actions){
        assert.equal(terminal,false);
        if(a.kind==='open'){assert.equal(active,null);assert.equal(a.token,++attempts);active=a.token;}
        else if(a.kind==='close'){assert.equal(a.token,active);active=null;}
        else if(a.kind==='next'){assert.equal(a.token,active);assert.equal(e.kind,'next');}
        else {assert.equal(active,null);terminal=true;}
      }
      assert.equal(active,t.state.active);assert.equal(attempts,t.state.attempts);
      assert.ok(attempts<=(s.policy.kind==='retry'?s.policy.count+1:s.policy.count));
      if(t.state.phase!=='active')assert.equal(active,null);
      if(s.phase==='closed')assert.deepEqual(t,{state:s,actions:[]});
      if(e.kind==='cancel')assert.equal(terminal,false);
      if(e.kind==='error'&&e.token===s.active&&s.policy.kind==='repeat')assert.equal(t.state.phase,'closed');
      if(e.kind==='complete'&&e.token===s.active&&s.policy.kind==='retry')assert.equal(t.state.phase,'closed');
      explore(t.state,depth-1);
    }
  };
  for(const kind of ['retry','repeat'])for(let count=0;count<=3;count++)explore(initialFeedback({kind,count}),5);
  assert.equal(prefixes-transitions,8);assert.ok(transitions>1000);
  console.log('CF-04 subscription feedback: '+prefixes+' bounded trace prefixes, '+transitions+' transitions');
});
test('CF04 contract: four distinct feedback forms and ten obligation IDs',()=>{
  const c=JSON.parse(readFileSync(new URL('../docs/CF-04-contract.json',import.meta.url),'utf8'));
  assert.equal(c.target,'rxjs@7.8.2');assert.equal(c.status,'candidate-not-adopted');
  assert.deepEqual(c.taxonomy.map(x=>x.kind),['state-recurrence','value-expansion','subscription-feedback','closed-loop-regulation']);
  assert.deepEqual(c.regulation.invariantBand,{min:band.min,max:band.max});
  assert.deepEqual(c.obligations,Array.from({length:10},(_,i)=>'CF04-V'+String(i+1).padStart(2,'0')));
});

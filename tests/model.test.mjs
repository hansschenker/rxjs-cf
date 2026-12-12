import { test } from 'node:test';
import assert from 'node:assert/strict';
import { initial, step } from '../dist/consistency.js';
const begin = revision => ({kind:'begin', revision});
const result = (revision, role, value) => ({kind:'result', revision, role, value});
const failure = (revision, role, error='failed') => ({kind:'failure', revision, role, error});
const outerComplete = {kind:'outer-complete'};
const cancel = {kind:'cancel'};
const next = (revision,a,b) => ({kind:'next', revision, a:{revision,value:a},b:{revision,value:b}});
const run = events => {
  let state=initial(); const actions=[];
  for(const e of events){const t=step(state,e);state=t.state;actions.push(...t.actions)}
  return {state,actions};
};
test('diamond coherence is revision-based, not value equality; role order does not matter',()=>{
  for(const roles of [['a','b'],['b','a']]){
    const [a,b]=roles;
    const r=run([begin(1),result(1,a,0),result(1,b,0),begin(2),result(2,a,0),result(1,b,0),result(2,b,0)]);
    assert.deepEqual(r.actions,[next(1,0,0),next(2,0,0)]);
  }
});
test('latest-only never publishes an obsolete or mixed revision',()=>{
  assert.deepEqual(run([begin(1),result(1,'a',2),begin(2),result(1,'b',3),result(2,'a',4),result(2,'b',6)]).actions,[next(2,4,6)]);
});
test('first result per role wins; repeated and stale failures ignored',()=>{
  assert.deepEqual(run([begin(1),begin(2),failure(1,'a'),result(2,'a',4),result(2,'a',99),failure(2,'a'),result(2,'b',6),result(2,'b',99)]).actions,[next(2,4,6)]);
});
test('completion waits for pending roles; after close no notifications',()=>{
  const r=run([begin(1),result(1,'a',2),outerComplete,begin(2),result(1,'b',3),failure(1,'a'),cancel]);
  assert.deepEqual(r.actions,[next(1,2,3),{kind:'complete'}]);assert.equal(r.state.status,'complete');
  assert.deepEqual(run([outerComplete]).actions,[{kind:'complete'}]);
  assert.deepEqual(run([begin(1),result(1,'a',2),result(1,'b',3),outerComplete]).actions,[next(1,2,3),{kind:'complete'}]);
});
test('current unresolved role failure terminates; cancellation does not emit terminal',()=>{
  const r=run([begin(1),result(1,'a',2),failure(1,'b','empty'),result(1,'b',3),outerComplete]);
  assert.deepEqual(r.actions,[{kind:'error',error:'empty'}]);assert.equal(r.state.status,'error');
  const c=run([begin(1),result(1,'a',2),cancel,result(1,'b',3),outerComplete]);assert.deepEqual(c.actions,[]);assert.equal(c.state.status,'cancelled');
  assert.deepEqual(run([begin(1),{kind:'outer-error',error:'outer'},result(1,'a',2)]).actions,[{kind:'error',error:'outer'}]);
});
test('invalid begin IDs rejected within active input',()=>{
  assert.throws(()=>run([begin(2),begin(1)]),RangeError);
  assert.throws(()=>run([begin(-1)]),RangeError);
  assert.throws(()=>run([begin(1.5)]),RangeError);
});
test('bounded exhaustive traces: coherence, freshness, at-most-once, terminal absorption, conditional progress',()=>{
  let traces=0; let transitions=0;
  const alphabet=[result(1,'a',2),result(1,'b',3),result(2,'a',4),result(2,'b',6),failure(1,'a'),failure(2,'b'),outerComplete,cancel,{kind:'outer-error',error:'outer'}];
  const visit=(state,history,depth,observed,closed)=>{
    traces++;
    if(depth===0)return;
    const events=[...alphabet];
    if(state.status==='active'&&!state.outerClosed&&(state.revision===null||state.revision<2)) events.push(begin((state.revision??0)+1));
    for(const e of events){
      transitions++;
      const t=step(state,e); const seen=new Set(observed);let end=closed;
      if(state.status!=='active'){assert.deepEqual(t.actions,[]);assert.deepEqual(t.state,state)}
      for(const a of t.actions){
        assert.equal(end,false,JSON.stringify(history));
        if(a.kind==='next'){
          assert.equal(a.a.revision,a.revision);assert.equal(a.b.revision,a.revision);
          assert.equal(a.revision,t.state.revision);assert.equal(seen.has(a.revision),false);seen.add(a.revision);
          assert.ok([1,2].includes(a.revision));
          assert.deepEqual([a.a.value,a.b.value],a.revision===1?[2,3]:[4,6]);
        }else end=true;
      }
      // Conditional progress: if the two current result slots are filled, publish on this transition if not previously published.
      if(state.status==='active'&& !state.published && t.state.a!==null && t.state.b!==null && t.state.status!=='error'){
        assert.equal(t.actions.filter(a=>a.kind==='next').length,1);
      }
      if(t.state.status==='cancelled')end=true;
      visit(t.state,[...history,e],depth-1,seen,end);
    }
  };
  visit(initial(),[],5,new Set(),false);
  assert.ok(traces>59049);console.log(`CF-01 explored ${traces} bounded trace prefixes, ${transitions} transitions`);
});

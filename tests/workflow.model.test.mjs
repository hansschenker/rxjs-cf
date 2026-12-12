import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {initialWorkflow,stepWorkflow} from '../dist/workflow.js';

const connect=at=>({kind:'connect',at});
const disconnect=(at,client)=>({kind:'disconnect',at,client});
const input=(at,generation,query)=>({kind:'source-next',at,generation,query});
const due=(at,generation,token)=>({kind:'timer-due',at,generation,token});
const result=(at,generation,token,value)=>({kind:'inner-next',at,generation,token,value});
const end=(at,generation,token)=>({kind:'inner-complete',at,generation,token});
const outerEnd=(at,generation)=>({kind:'source-complete',at,generation});
const outerError=(at,generation,error='outer')=>({kind:'source-error',at,generation,error});
const innerError=(at,generation,token,error='inner')=>({kind:'inner-error',at,generation,token,error});
const run=(events,d=3,initial=initialWorkflow(d))=>{
  let state=initial;const trace=[];
  for(const e of events){const t=stepWorkflow(state,e);state=t.state;trace.push(...t.actions.map(a=>({at:e.at,...a})));}
  return {state,trace};
};
const select=(trace,k)=>trace.filter(a=>a.kind===k);
const outputs=trace=>trace.filter(a=>['next','complete','error'].includes(a.kind));
const searchEvents=[
  connect(0),input(1,1,'a'),due(4,1,2),result(6,1,3,'x'),
  input(7,1,'b'),result(9,1,3,'y'),due(10,1,4),
  result(12,1,5,'z'),outerEnd(14,1),result(15,1,5,'z'),end(18,1,5)
];

test('CF03-V01: descriptions begin disconnected; first connect establishes source and state owner',()=>{
  const s=initialWorkflow(3);assert.equal(s.session,null);
  assert.deepEqual(stepWorkflow(s,connect(0)),{
    state:{time:0,dueTime:3,generation:1,serial:1,session:{generation:1,clients:[1],sourceOpen:true,pending:null,inner:null,last:null}},
    actions:[{kind:'attach',generation:1,client:1},{kind:'source-open',generation:1}]
  });
  assert.equal(s.session,null);
});

test('CF03-V02: input updates replace logical silence obligations; stale and early events cannot admit',()=>{
  const r=run([connect(0),input(1,1,'a'),input(2,1,'b'),due(3,1,3),due(4,1,2),due(5,1,3)]);
  assert.deepEqual(select(r.trace,'timer-arm').map(a=>[a.at,a.token,a.query,a.due]),[[1,2,'a',4],[2,3,'b',5]]);
  assert.deepEqual(select(r.trace,'timer-clear').map(a=>[a.at,a.token]),[[2,2],[5,3]]);
  assert.deepEqual(select(r.trace,'inner-open'),[{at:5,kind:'inner-open',generation:1,token:4,query:'b'}]);
});

test('CF03-V03: selected live-search witness, old result during debounce, latest admitted result and completion',()=>{
  const r=run(searchEvents);
  assert.deepEqual(outputs(r.trace),[
    {at:6,kind:'next',generation:1,client:1,token:3,value:'x'},
    {at:9,kind:'next',generation:1,client:1,token:3,value:'y'},
    {at:12,kind:'next',generation:1,client:1,token:5,value:'z'},
    {at:18,kind:'complete',generation:1,client:1}
  ]);
  assert.deepEqual(select(r.trace,'inner-open').map(a=>[a.at,a.token,a.query]),[[4,3,'a'],[10,5,'b']]);
  assert.deepEqual(select(r.trace,'inner-close').map(a=>[a.at,a.token]),[[10,3],[18,5]]);
  assert.deepEqual(select(r.trace,'source-close').map(a=>a.at),[14]);
  assert.deepEqual(r.trace.filter(a=>a.at===10).map(a=>a.kind),['timer-clear','inner-close','inner-open']);
  assert.equal(r.state.session,null);
});

test('CF03-V04: flush pending input on normal source completion; wait for inner; empty string is a value',()=>{
  const r=run([connect(0),input(1,1,''),outerEnd(2,1),due(4,1,2),result(5,1,3,'ok'),end(6,1,3)]);
  assert.deepEqual(select(r.trace,'inner-open').map(a=>[a.at,a.query]),[[2,'']]);
  assert.deepEqual(outputs(r.trace).map(a=>[a.at,a.kind,a.value]),[[5,'next','ok'],[6,'complete',undefined]]);
  assert.equal(r.state.session,null);
  assert.deepEqual(outputs(run([connect(0),outerEnd(1,1)]).trace).map(a=>a.kind),['complete']);
});

test('CF03-V05: source error discards pending; inner error closes all owned reservations',()=>{
  const a=run([connect(0),input(1,1,'a'),outerError(2,1),due(4,1,2)]);
  assert.equal(select(a.trace,'inner-open').length,0);
  assert.deepEqual(outputs(a.trace).map(x=>[x.kind,x.error]),[['error','outer']]);
  assert.deepEqual(select(a.trace,'timer-clear').map(x=>x.token),[2]);
  const b=run([connect(0),input(1,1,'a'),due(4,1,2),input(5,1,'b'),innerError(6,1,3),due(8,1,4)]);
  assert.equal(b.state.session,null);
  assert.deepEqual(outputs(b.trace).map(x=>[x.kind,x.error]),[['error','inner']]);
  assert.deepEqual(select(b.trace,'source-close').map(x=>x.at),[6]);
  assert.deepEqual(select(b.trace,'inner-close').map(x=>x.token),[3]);
  assert.deepEqual(select(b.trace,'timer-clear').map(x=>x.token),[2,4]);
});

test('CF03-V06: late attach has no replay; shared state, addressed notifications and final detach',()=>{
  const r=run([connect(0),input(1,1,'a'),due(4,1,2),result(5,1,3,'x'),connect(6),
    result(7,1,3,'x'),result(8,1,3,'y'),disconnect(9,1),input(10,1,'b'),disconnect(11,4),
    result(12,1,3,'z'),due(13,1,5)]);
  assert.deepEqual(select(r.trace,'source-open').map(a=>a.generation),[1]);
  assert.deepEqual(outputs(r.trace).map(a=>[a.at,a.client,a.value]),[[5,1,'x'],[8,1,'y'],[8,4,'y']]);
  assert.equal(select(r.trace,'source-close')[0].at,11);
  assert.equal(select(r.trace,'inner-close')[0].at,11);
  assert.equal(select(r.trace,'timer-clear').at(-1).at,11);
  assert.equal(r.state.session,null);
});

test('CF03-V07: generation reset prevents stale signals and resets distinct memory',()=>{
  const r=run([connect(0),input(1,1,'a'),due(4,1,2),result(5,1,3,'x'),
    disconnect(6,1),connect(7),input(8,2,'b'),due(11,2,5),result(12,1,3,'old'),
    disconnect(12,1),result(13,2,6,'x'),outerEnd(14,2),end(15,2,6)]);
  assert.deepEqual(outputs(r.trace).map(a=>[a.generation,a.client,a.kind,a.value]),[[1,1,'next','x'],[2,4,'next','x'],[2,4,'complete',undefined]]);
  assert.deepEqual(select(r.trace,'source-open').map(a=>a.generation),[1,2]);
  assert.equal(r.state.session,null);
  const e=run([connect(0),outerError(1,1),connect(2),outerEnd(3,2)]);
  assert.deepEqual(outputs(e.trace).map(a=>[a.generation,a.kind]),[[1,'error'],[2,'complete']]);
});

test('CF03-V08: equal logical times do not fix delivery order; invalid time and duration rejected',()=>{
  assert.throws(()=>initialWorkflow(0),RangeError);assert.throws(()=>initialWorkflow(1.5),RangeError);
  const base=run([connect(0),input(1,1,'a')]).state;
  assert.throws(()=>stepWorkflow(base,connect(0)),RangeError);
  const first=run([due(4,1,2),input(4,1,'b')],3,base);
  const second=run([input(4,1,'b'),due(4,1,2)],3,base);
  assert.deepEqual(select(first.trace,'inner-open').map(a=>a.query),['a']);
  assert.deepEqual(select(second.trace,'inner-open'),[]);
  assert.equal(second.state.session.pending.query,'b');
});

test('CF03 contract: all workflow dimensions, policy boundaries and ten obligation IDs recorded',()=>{
  const c=JSON.parse(readFileSync(new URL('../docs/CF-03-contract.json',import.meta.url),'utf8'));
  assert.equal(c.target,'rxjs@7.8.2');assert.equal(c.status,'candidate-not-adopted');
  assert.deepEqual(c.obligations,Array.from({length:10},(_,i)=>'CF03-V'+String(i+1).padStart(2,'0')));
  assert.ok(c.excluded.includes('arbitrary synchronous reentrant execution'));
  assert.equal(Object.keys(c.dimensions).length,5);
});

// Independent action ledger: named logical resources must be attached/opened before
// use, never opened twice, and closed exactly when absent from the resulting state.
const ledger=s=>{
  const a=s.session;
  return {clients:new Set(a?.clients??[]),source:a?.sourceOpen?a.generation:null,timer:a?.pending?.token??null,inner:a?.inner?.token??null};
};
const check=(before,event,t)=>{
  const l=ledger(before);
  const seen=[];
  for(const a of t.actions){
    switch(a.kind){
      case 'attach':assert.ok(!l.clients.has(a.client));l.clients.add(a.client);break;
      case 'detach':case 'complete':case 'error':assert.ok(l.clients.delete(a.client));break;
      case 'source-open':assert.equal(l.source,null);l.source=a.generation;break;
      case 'source-close':assert.equal(l.source,a.generation);l.source=null;break;
      case 'timer-arm':assert.equal(l.timer,null);l.timer=a.token;assert.ok(a.due>event.at);break;
      case 'timer-clear':assert.equal(l.timer,a.token);l.timer=null;break;
      case 'inner-open':assert.equal(l.inner,null);l.inner=a.token;break;
      case 'inner-close':assert.equal(l.inner,a.token);l.inner=null;break;
      case 'next':assert.ok(l.clients.has(a.client));assert.equal(l.inner,a.token);seen.push(a.client);break;
    }
  }
  assert.deepEqual(l,ledger(t.state));
  assert.ok(t.state.generation>=before.generation);
  const s=t.state.session;
  if(s){
    assert.ok(s.clients.length>0);assert.equal(s.generation,t.state.generation);
    if(!s.sourceOpen){assert.equal(s.pending,null);assert.ok(s.inner);}
    const ids=[...s.clients,...(s.pending?[s.pending.token]:[]),...(s.inner?[s.inner.token]:[])];
    assert.equal(new Set(ids).size,ids.length);
  }
  if(seen.length){
    assert.equal(event.kind,'inner-next');assert.equal(event.generation,before.session.generation);
    assert.equal(event.token,before.session.inner.token);assert.notEqual(event.value,before.session.last);
    assert.deepEqual(seen,before.session.clients);
    assert.equal(s.last,event.value);
  }
  if(event.kind==='disconnect')assert.equal(outputs(t.actions).length,0);
  if('generation' in event&&event.generation!==before.session?.generation)assert.deepEqual(t.actions,[]);
  if(event.kind==='timer-due'&&event.generation===before.session?.generation&&
    (event.token!==before.session?.pending?.token||event.at<before.session.pending.due))assert.deepEqual(t.actions,[]);
};
const eventDomain=s=>{
  const at=s.time+1,g=s.generation, a=s.session;
  if(!a)return [connect(at),result(at,g,0,'x'),disconnect(at,0)];
  const e=[input(at,g,'a'),input(at,g,'b'),outerEnd(at,g),outerError(at,g),
    disconnect(at,a.clients[0]),result(at,g-1,0,'x'),due(at,g,0)];
  if(a.clients.length<2)e.push(connect(at));
  if(a.pending){e.push(due(Math.max(at,a.pending.due),g,a.pending.token));if(at<a.pending.due)e.push(due(at,g,a.pending.token));}
  if(a.inner){e.push(result(at,g,a.inner.token,'x'),result(at,g,a.inner.token,'y'),end(at,g,a.inner.token),innerError(at,g,a.inner.token));}
  return e;
};
test('CF03-V09: bounded event-prefix exploration with independent resource ledger and safety invariants',()=>{
  let prefixes=0,transitions=0;
  const visit=(s,depth)=>{
    prefixes++;if(depth===0)return;
    for(const event of eventDomain(s)){
      const t=stepWorkflow(s,event);check(s,event,t);transitions++;visit(t.state,depth-1);
    }
  };
  visit(initialWorkflow(3),6);
  assert.equal(transitions,prefixes-1);assert.ok(prefixes>1000);
  console.log('CF-03 explored '+prefixes+' bounded trace prefixes, '+transitions+' transitions');
});

test('CF03-V04/V07: completion flush supersedes active inner; stale same-generation signals cannot affect replacement',()=>{
  const r=run([connect(0),input(1,1,'a'),due(4,1,2),result(6,1,3,'x'),input(7,1,'b'),outerEnd(8,1),
    result(9,1,3,'obsolete'),innerError(9,1,3),end(9,1,3),due(10,1,4),
    result(10,1,5,'z'),end(11,1,5)]);
  assert.deepEqual(r.trace.filter(a=>a.at===8).map(a=>a.kind),['source-close','timer-clear','inner-close','inner-open']);
  assert.deepEqual(select(r.trace,'inner-open').map(a=>[a.at,a.token,a.query]),[[4,3,'a'],[8,5,'b']]);
  assert.deepEqual(select(r.trace,'inner-close').map(a=>[a.at,a.token]),[[8,3],[11,5]]);
  assert.deepEqual(outputs(r.trace).map(a=>[a.at,a.kind,a.value]),[[6,'next','x'],[10,'next','z'],[11,'complete',undefined]]);
  assert.equal(r.state.session,null);
});

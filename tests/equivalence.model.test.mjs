import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {projectTrace,compareTraces,compareBehaviorSets} from '../dist/equivalence.js';
const scope=(level='E',extra={})=>({id:'cf05-fixture',scenario:'fixed-input-and-context',horizon:10,level,...extra});
const trace=(events,connections=[],extra={})=>({scopeId:'cf05-fixture',scenario:'fixed-input-and-context',horizon:10,capturedThrough:'E',completeCapture:true,events,connections,...extra});
const next=(at,value,boundary='view',causes)=>({kind:'next',at,boundary,value,...(causes?{causes}:{})});
const end=(at,boundary='view')=>({kind:'complete',at,boundary});
const error=(at,error='failed',boundary='view')=>({kind:'error',at,boundary,error});
const effect=(at,value,name='project')=>({kind:'effect',at,name,value});
const interval=(openedAt,closedAt,role='source',occurrence=1)=>({role,occurrence,openedAt,closedAt});
const match=(level,a,b)=>compareTraces(scope(level),a,b).kind==='match-in-scope';
const relation=(a,b)=>compareBehaviorSets(scope('V'),a,b).relation;
const a=trace([next(1,'a'),end(2)],[interval(0,2)]);
const b=trace([next(1,'b'),end(2)],[interval(0,2)]);
const c=trace([next(1,'c'),end(2)],[interval(0,2)]);

test('CF05-V01: exact projection hierarchy and first distinguishing notification',()=>{
  const t=trace([effect(0,1),next(1,2),end(2)],[interval(0,2)]);
  const get=level=>projectTrace(scope(level),t).projection;
  assert.deepEqual(get('V'),{notifications:[['view',2,[]]],connections:[],effects:[]});
  assert.deepEqual(get('N').notifications,[['next',1,'view',2,[]],['complete',2,'view']]);
  assert.deepEqual(get('L').connections,[['source',1,0,2]]);
  assert.deepEqual(get('E').effects,[['effect',0,'project',1],['next',1,'view',2,[]],['complete',2,'view']]);
  assert.deepEqual(compareTraces(scope('V'),a,b),{kind:'mismatch',difference:{lane:'notifications',index:0,left:['view','a',[]],right:['view','b',[]]}});
});
test('CF05-V02: equal next values do not establish time or terminal equivalence',()=>{
  const delayed=trace([next(4,'a'),end(5)],[interval(0,5)]);
  const failed=trace([next(1,'a'),error(2)],[interval(0,2)]);
  const ongoing=trace([next(1,'a')],[interval(0,null)]);
  for(const t of [delayed,failed,ongoing]){
    assert.ok(match('V',a,t));assert.ok(!match('N',a,t));
  }
  assert.equal(compareTraces(scope('N'),a,ongoing).difference.right,null);
  assert.ok(match('V',trace([]),trace([end(0)])));
  assert.ok(!match('N',trace([]),trace([end(0)])));
});
test('CF05-V03: connection identities, intervals, multiplicity and active horizon',()=>{
  const late=trace(a.events,[interval(1,2)]);
  const open=trace(a.events,[interval(0,null)]);
  const twice=trace(a.events,[interval(0,2),interval(0,2,'source',2)]);
  for(const t of [late,open,twice]){
    assert.ok(match('N',a,t));assert.ok(!match('L',a,t));
    assert.equal(compareTraces(scope('L'),a,t).difference.lane,'connections');
  }
  const first=trace(a.events,[interval(0,2,'z'),interval(1,2,'a')]);
  const reordered=trace(a.events,[...first.connections].reverse());
  assert.ok(match('L',first,reordered));
});
test('CF05-V04: effects distinguish otherwise equal lifecycle; order relative to next is retained',()=>{
  const l=trace([effect(1,'x'),next(1,'a'),end(2)],[interval(0,2)]);
  const r=trace([next(1,'a'),effect(1,'x'),end(2)],[interval(0,2)]);
  assert.ok(match('L',l,r));assert.ok(!match('E',l,r));
  assert.equal(compareTraces(scope('E'),l,r).difference.lane,'effects');
  assert.ok(!match('E',l,trace([effect(1,'x'),effect(1,'x'),next(1,'a'),end(2)],[interval(0,2)])));
});
test('CF05-V05: causality is orthogonal; role order is normalized, missing provenance is inconclusive',()=>{
  const s=scope('V',{causal:{boundary:'view',roles:['tax','discount']}});
  const same=[{role:'tax',revision:'cart/g1/r2'},{role:'discount',revision:'cart/g1/r2'}];
  const mixed=[same[0],{role:'discount',revision:'cart/g1/r1'}];
  const l=trace([next(1,100,'view',same)]),r=trace([next(1,100,'view',mixed)]);
  assert.ok(match('E',l,r)); // no causal overlay requested
  assert.equal(compareTraces(s,l,r).kind,'mismatch');
  assert.equal(compareTraces(s,l,trace([next(1,100,'view',[...same].reverse())])).kind,'match-in-scope');
  const absent=compareTraces(s,l,trace([next(1,100)]));
  assert.equal(absent.kind,'inconclusive');assert.equal(absent.side,'right');
  assert.equal(compareTraces(s,l,trace([next(1,100,'view',[same[0]])])).kind,'inconclusive');
  assert.equal(compareTraces(s,l,trace([next(1,100,'view',[same[0],same[0]])])).kind,'inconclusive');
  assert.equal(compareTraces(s,r,r).kind,'match-in-scope'); // equality is not coherence correctness
});
test('CF05-V06: fail closed for scope, horizon, missing capture and malformed traces',()=>{
  const bad=[
    {...a,scopeId:'other'},{...a,scenario:'other'},{...a,horizon:9},
    {...a,completeCapture:false},{...a,capturedThrough:'N'},{...a,connections:undefined},
    {...a,events:undefined},null,
    trace([next(11,'a')]),trace([next(2,'a'),next(1,'b')]),
    trace([end(1),next(2,'a')]),trace([end(1),end(1)]),
    trace([next(1,undefined)]),trace([next(1,{x:1})]),trace([next(1,NaN)]),trace([next(1,-0)]),
    trace([error(1,'')]),trace([next(1,'a','')]),trace([{kind:'invalid',at:1}]),
    trace(a.events,[interval(3,2)]),trace(a.events,[interval(0,11)]),
    trace(a.events,[interval(0,2),interval(1,2)])
  ];
  for(const t of bad){
    const r=compareTraces(scope(),a,t);assert.equal(r.kind,'inconclusive',JSON.stringify(t));assert.equal(r.side,'right');
  }
  assert.equal(compareTraces(scope('N'),a,{...a,capturedThrough:'N',connections:undefined}).kind,'match-in-scope');
  assert.equal(compareBehaviorSets(scope(),[],[a]).kind,'inconclusive');
  assert.equal(compareBehaviorSets(scope(),[a],[{...a,completeCapture:false}]).kind,'inconclusive');
});
test('CF05-V07: finite behavior equality and directional inclusion; duplicates are not extra behaviors',()=>{
  assert.deepEqual(compareBehaviorSets(scope('V'),[a,a],[a]),{kind:'classified-recorded-sets',relation:'equal',leftOnly:[],rightOnly:[],leftDistinct:1,rightDistinct:1});
  assert.deepEqual(compareBehaviorSets(scope('V'),[a],[a,b]),{kind:'classified-recorded-sets',relation:'left-proper-subset',leftOnly:[],rightOnly:[1],leftDistinct:1,rightDistinct:2});
  assert.equal(relation([a,b],[a]),'right-proper-subset');
  assert.equal(relation([a,b],[a,c]),'incomparable');
});
test('CF05-V07: exhaustive finite set relation and transitivity checks over three behaviors',()=>{
  const atoms=[a,b,c];const sets=Array.from({length:7},(_,i)=>({mask:i+1,traces:atoms.filter((_,j)=>((i+1)&(1<<j))!==0)}));
  let pairs=0,triples=0;
  const sub=(x,y)=>(x&y)===x;
  for(const x of sets)for(const y of sets){
    const expected=x.mask===y.mask?'equal':sub(x.mask,y.mask)?'left-proper-subset':sub(y.mask,x.mask)?'right-proper-subset':'incomparable';
    assert.equal(relation(x.traces,y.traces),expected);pairs++;
    for(const z of sets){
      const le=(u,v)=>['equal','left-proper-subset'].includes(relation(u.traces,v.traces));
      if(le(x,y)&&le(y,z))assert.ok(le(x,z));
      if(relation(x.traces,y.traces)==='equal'&&relation(y.traces,z.traces)==='equal')assert.equal(relation(x.traces,z.traces),'equal');
      triples++;
    }
  }
  assert.equal(pairs,49);assert.equal(triples,343);
  console.log('CF-05 set algebra: '+pairs+' pairs, '+triples+' triples');
});
test('CF05-V08: projection hierarchy on finite traces; stronger match implies weaker match in this profile',()=>{
  const samples=[a,b,c,trace(a.events,[interval(1,2)]),trace([effect(1,'x'),...a.events],a.connections),trace([next(2,'a'),end(3)],a.connections),trace([])];
  let checks=0;
  for(const x of samples)for(const y of samples){
    const levels=['V','N','L','E'];
    for(let i=0;i<levels.length;i++){
      const result=match(levels[i],x,y);
      for(let j=0;j<i;j++)if(result)assert.ok(match(levels[j],x,y));
      checks++;
    }
  }
  assert.equal(checks,196);console.log('CF-05 observation hierarchy comparisons: '+checks);
});
test('CF05-V09: address and same-time delivery order distinguish broadcasts',()=>{
  const l=trace([next(1,1,'A'),next(1,2,'A'),next(1,2,'B'),next(1,1,'B')]);
  const r=trace([next(1,1,'A'),next(1,1,'B'),next(1,2,'A'),next(1,2,'B')]);
  assert.ok(!match('V',l,r));
  assert.ok(!match('V',trace([next(1,1,'A')]),trace([next(1,1,'B')])));
});
test('CF05 contract: all observation levels and ten obligations are explicit',()=>{
  const c=JSON.parse(readFileSync(new URL('../docs/CF-05-contract.json',import.meta.url),'utf8'));
  assert.equal(c.status,'candidate-not-adopted');assert.equal(c.target,'rxjs@7.8.2');
  assert.deepEqual(c.observationOrder,['V','N','L','E']);
  assert.deepEqual(c.obligations,Array.from({length:10},(_,i)=>'CF05-V'+String(i+1).padStart(2,'0')));
});

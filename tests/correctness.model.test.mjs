import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {verifySuite} from '../dist/correctness.js';
const fixture=JSON.parse(readFileSync(new URL('../examples/CF-06-suite.json',import.meta.url),'utf8'));
const contractDoc=JSON.parse(readFileSync(new URL('../docs/CF-06-contract.json',import.meta.url),'utf8'));
const candidate='candidate:example-v1';
const scope={id:'test-contract',scenario:'case-a',horizon:10,level:'E'};
const next=(at,value,boundary='view',causes)=>({kind:'next',at,boundary,value,...(causes?{causes}:{})});
const terminal=(at,kind='complete',boundary='view',error='failure')=>({kind,at,boundary,...(kind==='error'?{error}:{})});
const effect=(at,name,value)=>({kind:'effect',at,name,value});
const interval=(openedAt,closedAt,role='source',occurrence=1)=>({role,occurrence,openedAt,closedAt});
const trace=(s,events,connections=[],extra={})=>({scopeId:s.id,scenario:s.scenario,horizon:s.horizon,capturedThrough:'E',completeCapture:true,events,connections,...extra});
const rule={id:'R1',description:'Independently declared fixture expectation'};
const obligation=(kind,extra,id='O1')=>({id,rule:'R1',kind,...extra});
const makeContract=(obligations,sc=scope)=>({id:'test-suite',target:'rxjs@7.8.2',rules:[rule],cases:[{id:sc.scenario,scope:sc,assumptions:['environment'],obligations}]});
const makeRecord=(s,t)=>({caseId:s.id,ref:'capture:fixture',assumptions:s.assumptions.map(id=>({id,status:'confirmed',ref:'review:'+id})),trace:t});
const bundle=(c,records)=>({contractId:c.id,candidate,records});
const run=(c,t)=>verifySuite(c,candidate,bundle(c,[makeRecord(c.cases[0],t)]));
const one=(o,t,s=scope)=>run(makeContract([o],s),t);
const statuses=r=>r.cases.flatMap(c=>c.results.map(x=>x.status));
const count=obligation('next-count',{boundary:'view',from:0,through:10,count:1});
const response=obligation('response',{trigger:{name:'begin',at:1,value:'request'},boundary:'view',value:'ok',deadline:5});
const base=trace(scope,[effect(1,'begin','request'),next(4,'ok'),terminal(5)],[interval(0,5)]);

test('CF06-V01: manifest maps all ten business rules to 36 unique obligations across five required cases',()=>{
  assert.equal(fixture.cases.length,5);assert.equal(fixture.rules.length,10);
  const os=fixture.cases.flatMap(s=>s.obligations);
  assert.equal(os.length,36);assert.equal(new Set(os.map(o=>o.id)).size,36);
  assert.deepEqual([...new Set(os.map(o=>o.rule))].sort(),fixture.rules.map(r=>r.id).sort());
  assert.deepEqual(contractDoc.foundations.map(f=>f.id),['CF-01','CF-02','CF-03','CF-04','CF-05']);
  assert.deepEqual(contractDoc.obligations,Array.from({length:10},(_,i)=>'CF06-V'+String(i+1).padStart(2,'0')));
});
test('CF06-V02: allowed-set membership is directional, not equality of all allowed behaviors',()=>{
  const a=trace(scope,[next(2,'a'),terminal(3)]),b=trace(scope,[next(2,'b'),terminal(3)]);
  const o=obligation('allowed-traces',{level:'N',allowed:[a,b]});
  assert.equal(one(o,a).kind,'passed-declared-checks');
  assert.equal(one(o,b).kind,'passed-declared-checks');
  const r=one(o,trace(scope,[next(2,'c'),terminal(3)]));
  assert.equal(r.kind,'rejected');assert.equal(r.cases[0].results[0].witness.length,2);
  assert.equal(one({...o,allowed:[]},a).kind,'inconclusive');
});
test('CF06-V03: safety alone can pass silently; an independent response/count detects vacuity',()=>{
  const sc={...scope,causal:{boundary:'view',roles:['tax','discount']}};
  const safety=obligation('same-revision',{boundary:'view'},'safe');
  const l=trace(sc,[effect(1,'begin','request')]);
  assert.equal(one(safety,l,sc).kind,'passed-declared-checks');
  const suite=makeContract([safety,{...response,id:'progress'}],sc);
  const r=run(suite,l);
  assert.equal(r.kind,'rejected');assert.deepEqual(statuses(r),['passed','failed']);
});
test('CF06-V03: response trigger is independent, unique, ordered and bounded by deadline',()=>{
  assert.equal(one(response,base).kind,'passed-declared-checks');
  assert.equal(one(response,trace(scope,[effect(1,'begin','request'),next(5,'ok')])).kind,'passed-declared-checks');
  assert.equal(one(response,trace(scope,[effect(1,'begin','request'),next(6,'ok')])).kind,'rejected');
  assert.equal(one(response,trace(scope,[next(0,'ok'),effect(1,'begin','request')])).kind,'rejected');
  assert.equal(one(response,trace(scope,[next(1,'ok'),effect(1,'begin','request')])).kind,'rejected');
  assert.equal(one(response,trace(scope,[effect(1,'begin','request'),next(1,'ok')])).kind,'passed-declared-checks');
  assert.equal(one(response,trace(scope,[next(4,'ok')])).kind,'inconclusive');
  assert.equal(one(response,trace(scope,[effect(1,'begin','request'),effect(1,'begin','request'),next(4,'ok')])).kind,'inconclusive');
});
test('CF06-V04: short horizon is inconclusive, not successful absence or a disproven later response',()=>{
  const sc={...scope,horizon:3};const t=trace(sc,[effect(1,'begin','request')]);
  assert.equal(one(response,t,sc).kind,'inconclusive');
  assert.equal(one(count,t,sc).kind,'inconclusive');
  const o=obligation('terminal',{boundary:'view',expected:{kind:'complete',at:5}});
  assert.equal(one(o,t,sc).kind,'inconclusive');
});
test('CF06-V05: independent causal safety detects mixed revisions; missing provenance blocks',()=>{
  const sc={...scope,causal:{boundary:'view',roles:['tax','discount']}};
  const o=obligation('same-revision',{boundary:'view'});
  const coherent=[{role:'tax',revision:'cart/g1/r2'},{role:'discount',revision:'cart/g1/r2'}];
  const mixed=[coherent[0],{role:'discount',revision:'cart/g1/r1'}];
  assert.equal(one(o,trace(sc,[next(2,0,'view',coherent)]),sc).kind,'passed-declared-checks');
  assert.equal(one(o,trace(sc,[next(2,0,'view',mixed)]),sc).kind,'rejected');
  assert.equal(one(o,trace(sc,[next(2,0)]),sc).kind,'inconclusive');
});
test('CF06-V06: exact connection occurrences, cancellation and effects are separate obligations',()=>{
  const cs=obligation('connections',{role:'source',expected:[interval(0,5)]},'life');
  const ef=obligation('effect-count',{name:'begin',from:0,through:10,count:1},'effects');
  const end=obligation('terminal',{boundary:'view',expected:{kind:'complete',at:5}},'term');
  const c=makeContract([cs,ef,end]);
  assert.equal(run(c,base).kind,'passed-declared-checks');
  assert.equal(one({...ef,value:'request'},base).kind,'passed-declared-checks');
  assert.equal(one({...ef,value:'other'},base).kind,'rejected');
  const wrong=trace(scope,[effect(1,'begin','request'),effect(1,'begin','request'),next(4,'ok'),terminal(5)],[interval(0,null)]);
  const r=run(c,wrong);assert.equal(r.kind,'rejected');assert.deepEqual(statuses(r),['failed','failed','passed']);
  assert.equal(one({...cs,expected:[]},trace(scope,[],[])).kind,'passed-declared-checks');
  assert.equal(one({...cs,expected:[]},base).kind,'rejected');
  const cancel=obligation('terminal',{boundary:'view',expected:null});
  assert.equal(one(cancel,trace(scope,[next(1,'x')],[interval(0,2)])).kind,'passed-declared-checks');
  assert.equal(one(cancel,trace(scope,[next(1,'x'),terminal(2)],[interval(0,2)])).kind,'rejected');
});
test('CF06-V07: assumptions and evidence identity must match; no implicit default',()=>{
  const c=makeContract([count]);const e=makeRecord(c.cases[0],base);
  for(const change of [{assumptions:[]},{assumptions:[{id:'environment',status:'unknown',ref:'x'}]},
    {assumptions:[{id:'environment',status:'violated',ref:'x'}]},
    {assumptions:[{id:'environment',status:'confirmed',ref:' '}]},
    {assumptions:[...e.assumptions,...e.assumptions]},{ref:''}]){
    assert.equal(verifySuite(c,candidate,bundle(c,[{...e,...change}])).kind,'inconclusive');
  }
  assert.equal(verifySuite(c,'different',bundle(c,[e])).kind,'inconclusive');
  assert.equal(verifySuite(c,candidate,{...bundle(c,[e]),contractId:'wrong'}).kind,'inconclusive');
  assert.equal(verifySuite(c,candidate,bundle(c,[e,e])).kind,'inconclusive');
  assert.equal(verifySuite(c,candidate,bundle(c,[{...e,caseId:'other'}])).kind,'inconclusive');
  assert.equal(run(c,{...base,completeCapture:false}).kind,'inconclusive');
  assert.equal(run(c,{...base,capturedThrough:'N'}).kind,'inconclusive');
});
test('CF06-V08: reject vacuous suites, unmapped rules, duplicate IDs, invalid level and expected trace',()=>{
  const c=makeContract([count]);
  for(const invalid of [{...c,cases:[]},{...c,rules:[]},{...c,rules:[...c.rules,{id:'R2',description:'not mapped'}]},
    {...c,cases:[{...c.cases[0],obligations:[]}]},
    {...c,cases:[{...c.cases[0],obligations:[count,count]}]},
    {...c,cases:[{...c.cases[0],scope:{...scope,level:'V'}}]},
    makeContract([obligation('allowed-traces',{level:'N',allowed:[{...base,scenario:'wrong'}]})]),
    makeContract([obligation('same-revision',{boundary:'view'})]),
    makeContract([{...count,through:-1}])]){
    const r=verifySuite(invalid,candidate,bundle(invalid,[]));assert.equal(r.kind,'inconclusive');assert.ok(r.reasons.length);
  }
});
test('CF06-V08: explicit coverage for every required scenario and obligation; failure has precedence',()=>{
  const cs=[0,1,2].map(i=>{
    const s={...scope,scenario:'case-'+i};
    return {id:s.scenario,scope:s,assumptions:['environment'],obligations:[{...count,id:'O'+i}]};
  });
  const c={id:'three-cases',target:'rxjs@7.8.2',rules:[rule],cases:cs};
  let combinations=0;
  for(const a of ['pass','fail','missing'])for(const b of ['pass','fail','missing'])for(const d of ['pass','fail','missing']){
    const outcomes=[a,b,d];const records=cs.flatMap((s,i)=>outcomes[i]==='missing'?[]:[makeRecord(s,trace(s.scope,outcomes[i]==='pass'?[next(1,1)]:[]))]);
    const r=verifySuite(c,candidate,bundle(c,records));
    assert.equal(r.kind,outcomes.includes('fail')?'rejected':outcomes.includes('missing')?'inconclusive':'passed-declared-checks');
    assert.equal(r.coverage.requiredCases,3);assert.equal(r.coverage.requiredObligations,3);
    assert.equal(r.coverage.passedCases,outcomes.filter(x=>x==='pass').length);
    assert.equal(r.coverage.passedObligations,outcomes.filter(x=>x==='pass').length);
    combinations++;
  }
  assert.equal(combinations,27);console.log('CF-06 suite gate combinations: '+combinations);
});
test('CF06-V09: all bounded response timing/trigger combinations agree with an independent finite oracle',()=>{
  let cases=0;
  for(let trigger=0;trigger<=4;trigger++)for(let deadline=trigger;deadline<=6;deadline++)for(let at=-1;at<=7;at++)for(const present of [false,true]){
    const o=obligation('response',{trigger:{name:'begin',at:trigger,value:'request'},boundary:'view',value:'ok',deadline});
    const es=[...(present?[effect(trigger,'begin','request')]:[]),...(at<0?[]:[next(at,'ok')])].sort((a,b)=>a.at-b.at);
    const expected=!present?'inconclusive':at>=trigger&&at<=deadline?'passed-declared-checks':'rejected';
    assert.equal(one(o,trace(scope,es)).kind,expected);cases++;
  }
  console.log('CF-06 bounded response cases: '+cases);assert.equal(cases,450);
});
test('CF06-V10: failures include rule and obligation IDs, usable witness and coverage rather than a universal correctness claim',()=>{
  const r=run(makeContract([count]),trace(scope,[]));
  assert.equal(r.kind,'rejected');assert.equal(r.cases[0].results[0].id,'O1');assert.equal(r.cases[0].results[0].rule,'R1');
  assert.deepEqual(r.cases[0].results[0].witness,[]);
  assert.equal(r.cases[0].evidenceRef,'capture:fixture');assert.equal(r.coverage.passedObligations,0);
  assert.equal(run(makeContract([count]),base).kind,'passed-declared-checks');
});

test('CF06-V10: illustrative rule-to-intention-to-plan-to-evidence links cover every obligation exactly once',()=>{
  const links=JSON.parse(readFileSync(new URL('../examples/CF-06-traceability.json',import.meta.url),'utf8'));
  assert.equal(links.contractId,fixture.id);assert.equal(links.status,'illustrative-not-canonical-rim-or-plan');
  assert.deepEqual(links.links.map(x=>x.rule).sort(),fixture.rules.map(r=>r.id).sort());
  const decisions=new Set(links.decisions.map(d=>d.id)),stages=new Set(links.stages.map(s=>s.id));
  const obligationIDs=[];
  for(const link of links.links){
    assert.ok(decisions.has(link.decision));assert.ok(link.stages.length&&link.stages.every(s=>stages.has(s)));
    assert.ok(link.realization.length);
    for(const ref of link.obligations){
      const ob=fixture.cases.find(c=>c.id===ref.case).obligations.find(o=>o.id===ref.id);
      assert.equal(ob.rule,link.rule);obligationIDs.push(ref.id);
    }
  }
  assert.deepEqual(obligationIDs.sort(),fixture.cases.flatMap(c=>c.obligations.map(o=>o.id)).sort());
});

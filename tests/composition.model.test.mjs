import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import { assessLaw,then,identity,safeCountSum,cascade,passThrough,runWord } from '../dist/composition.js';
const catalog=JSON.parse(readFileSync(new URL('../docs/CF-02-contract.json',import.meta.url),'utf8'));
const request=(law,level=law.maxLevel)=>({target:catalog.target,lawId:law.id,level,evidence:law.required.map(condition=>({condition,status:'confirmed',ref:'fixture:'+condition}))});
test('CF02-G01: all 15 canonical laws linked, complete conditions and counterexample references',()=>{
  assert.deepEqual(catalog.laws.map(l=>l.id),Array.from({length:15},(_,i)=>'A'+String(i+1).padStart(2,'0')));
  assert.equal(catalog.counterexamples.length,12);
  const ids=new Set([...catalog.counterexamples,...catalog.supplemental].map(c=>c.id));
  for(const l of catalog.laws){
    assert.ok(catalog.observationOrder.includes(l.maxLevel));assert.equal(l.upstreamId,l.id);
    assert.equal(new Set(l.required).size,l.required.length);
    assert.ok(catalog.commonConditions.every(c=>l.required.includes(c)));
    assert.ok(l.required.every(c=>typeof catalog.conditions[c]==='string'));
    assert.ok(l.counterexamples.length&&l.counterexamples.every(c=>ids.has(c)));
  }
});
test('CF02-G02: complete declarations make every law eligible for review, never automatically accepted',()=>{
  for(const law of catalog.laws){
    const result=assessLaw(catalog,request(law));
    assert.equal(result.kind,'eligible-for-review');
    assert.equal(result.mode,law.mode);
    assert.deepEqual(result.evidenceRefs,law.required.map(c=>'fixture:'+c));
  }
  assert.equal(assessLaw(catalog,request(catalog.laws.at(-1))).mode,'construction-only');
});
test('CF02-G03: each missing, unknown or violated condition blocks every law individually',()=>{
  let checks=0;
  for(const law of catalog.laws)for(const condition of law.required)for(const mode of ['missing','unknown','violated']){
    const r=request(law);
    r.evidence=mode==='missing'?r.evidence.filter(e=>e.condition!==condition):r.evidence.map(e=>e.condition===condition?{...e,status:mode}:e);
    const result=assessLaw(catalog,r);assert.equal(result.kind,'blocked');
    assert.ok(result.reasons.includes(condition+': '+mode));checks++;
  }
  assert.ok(checks>0);console.log('CF-02 individual guard rejection checks: '+checks);
});
test('CF02-G04: observation-level guard checks all four levels of all 15 laws',()=>{
  for(const law of catalog.laws)for(const level of catalog.observationOrder){
    const result=assessLaw(catalog,request(law,level));
    assert.equal(result.kind,catalog.observationOrder.indexOf(level)<=catalog.observationOrder.indexOf(law.maxLevel)?'eligible-for-review':'blocked');
  }
});
test('CF02-G05: invalid IDs, duplicate evidence, unsupported target, missing references and malformed request fail closed',()=>{
  const law=catalog.laws[3],r=request(law);
  for(const bad of [null,{}, {...r,target:'rxjs@8'}, {...r,lawId:'invented'}, {...r,level:'all'},
    {...r,evidence:[...r.evidence,r.evidence[0]]},
    {...r,evidence:[{condition:'invented',status:'confirmed',ref:'x'}]},
    {...r,evidence:[{...r.evidence[0],status:'maybe'}]},
    {...r,evidence:[{...r.evidence[0],ref:' '}]},
    {...r,evidence:[null]}])assert.equal(assessLaw(catalog,bad).kind,'invalid');
  const r2=request(law);r2.evidence=r2.evidence.map(e=>e.condition==='causal-contract'?{...e,status:'unknown'}:e);
  assert.equal(assessLaw(catalog,r2).kind,'blocked');
});
test('CF02-G06: safe integer arithmetic and ordered description application',()=>{
  assert.equal(safeCountSum(2,3),5);assert.equal(safeCountSum(Number.MAX_SAFE_INTEGER,1),undefined);
  for(const v of [-1,0.5,NaN,Infinity,'1'])assert.equal(safeCountSum(v,1),undefined);
  const calls=[];const p=x=>{calls.push('p');return x+1},q=x=>{calls.push('q');return String(x)};
  const f=then(p,q);assert.deepEqual(calls,[]);assert.equal(f(1),'2');assert.deepEqual(calls,['p','q']);
  assert.equal(then(identity,f)(1),'2');
});
const p={initial:()=>0,step:(s,x)=>({state:s+1,outputs:x===0?[]:x<0?[x,s]:[x]})};
const q={initial:()=>0,step:(s,x)=>({state:s+x,outputs:[s+x]})};
const r={initial:()=>0,step:(s,x)=>({state:s+1,outputs:x%2===0?[x,s]:[]})};
const run=(m,word)=>runWord(m,m.initial(),word);
const words=function*(n,prefix=[]){yield prefix;if(n>0)for(const x of [-1,0,1])yield* words(n-1,[...prefix,x]);};
test('CF02-T01: ordered zero/many output cascade with independent expected trace',()=>{
  const m=cascade(p,q);
  assert.deepEqual(run(m,[-1,0,1]),{state:[3,0],outputs:[-1,-1,0]});
});
test('CF02-T02: finite-word associativity and both identities through length five',()=>{
  let count=0;
  for(const word of words(5)){
    const a=run(cascade(cascade(p,q),r),word),b=run(cascade(p,cascade(q,r)),word);
    assert.deepEqual(a.outputs,b.outputs);
    assert.deepEqual([a.state[0][0],a.state[0][1],a.state[1]],[b.state[0],b.state[1][0],b.state[1][1]]);
    const direct=run(p,word),left=run(cascade(passThrough(),p),word),right=run(cascade(p,passThrough()),word);
    assert.deepEqual(left.outputs,direct.outputs);assert.deepEqual(right.outputs,direct.outputs);
    assert.equal(left.state[1],direct.state);assert.equal(right.state[0],direct.state);
    count++;
  }
  assert.equal(count,364);console.log('CF-02 finite input words: '+count+'; three algebra relations per word');
});

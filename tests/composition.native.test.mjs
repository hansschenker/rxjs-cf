// Regression witnesses adapted from the pinned rxjs-topology-policy M04 catalogue.
// Upstream commit ee19e524babefb0451f79b04ab3c65cea3c84c42, test/algebra.test.mjs blob a8dfe22b2375ce1ff788ed111e2947ab1a3f41a5.
// A01–A14 and C01–C12 retained; A15 is only a local ordered-description analogue,
// not a reimplementation or verification of the authoritative policy adapter.
import test from 'node:test';
import assert from 'node:assert/strict';
import * as r from 'rxjs';
import { TestScheduler } from 'rxjs/testing';
import { then as compose } from '../dist-native/composition.js';

const collect = x => r.lastValueFrom(x.pipe(r.toArray()));
const virtual = f => new TestScheduler((a,b)=>assert.deepEqual(a,b)).run(f);
const identity = x => x;
const equivalent = async (xs,left,right) => assert.deepEqual(await collect(left(r.from(xs))),await collect(right(r.from(xs))));
const examples = [[],[1],[0,1,2,3],[-2,0,4,4,7]];
const laws = {
 A01: async()=>{for(const xs of examples){await equivalent(xs,compose(identity,r.map(x=>x+1)),r.map(x=>x+1));await equivalent(xs,compose(r.map(x=>x+1),identity),r.map(x=>x+1))}},
 A02: async()=>{const p=r.map(x=>x+1),q=r.filter(x=>x%2===0),s=r.map(x=>String(x));for(const xs of examples)await equivalent(xs,compose(compose(p,q),s),compose(p,compose(q,s)))},
 A03: async()=>{for(const xs of examples)await equivalent(xs,r.map(identity),identity)},
 A04: async()=>{for(const xs of examples)await equivalent(xs,compose(r.map(x=>x+1),r.map(x=>x*2)),r.map(x=>(x+1)*2));virtual(({cold,expectObservable,expectSubscriptions})=>{const src=cold('-a-b-#',{a:1,b:2},'boom');expectObservable(src.pipe(r.map(x=>x+1),r.map(x=>x*2))).toBe('-a-b-#',{a:4,b:6},'boom');expectObservable(src.pipe(r.map(x=>(x+1)*2))).toBe('-a-b-#',{a:4,b:6},'boom');expectSubscriptions(src.subscriptions).toBe(['^----!','^----!'])})},
 A05: async()=>{const p=x=>x>0,q=x=>x%2===0;for(const xs of examples)await equivalent(xs,compose(r.filter(p),r.filter(q)),r.filter(x=>p(x)&&q(x)))},
 A06: async()=>{for(const xs of examples)for(const n of [0,1,3,8])for(const m of [0,2,5])await equivalent(xs,compose(r.take(n),r.take(m)),r.take(Math.min(n,m)));virtual(({cold,expectObservable,expectSubscriptions})=>{const s=cold('-a-b-c-d|');expectObservable(s.pipe(r.take(3),r.take(2))).toBe('-a-(b|)');expectObservable(s.pipe(r.take(2))).toBe('-a-(b|)');expectSubscriptions(s.subscriptions).toBe(['^--!','^--!'])})},
 A07: async()=>{for(const xs of examples)for(const n of [0,1,3])for(const m of [0,2,5])await equivalent(xs,compose(r.skip(n),r.skip(m)),r.skip(n+m))},
 A08: async()=>{const f=(s,v)=>s+v;for(const xs of examples.filter(x=>x.length))await equivalent(xs,compose(r.scan(f,5),r.last()),r.reduce(f,5))},
 A09: ()=>virtual(({cold,expectObservable,expectSubscriptions})=>{for(const [marbles,err] of [['-a-b-|',undefined],['-a-b-#','boom']]){const src=cold(marbles,undefined,err);expectObservable(src.pipe(r.materialize(),r.dematerialize())).toBe(marbles,undefined,err);expectSubscriptions(src.subscriptions).toBe('^----!')}}),
 A10: ()=>virtual(({cold,expectObservable})=>{const src=cold('-a-b---|',{a:1,b:2});const f=x=>cold('--x--|',{x:x*10});expectObservable(src.pipe(r.mergeMap(f))).toBe('---a-b--|',{a:10,b:20});expectObservable(src.pipe(r.map(f),r.mergeAll())).toBe('---a-b--|',{a:10,b:20})}),
 A11: async()=>{const a=r.of(1),b=r.of(2,3),c=r.of(4);assert.deepEqual(await collect(r.concat(r.concat(a,b),c)),await collect(r.concat(a,r.concat(b,c))))},
 A12: async()=>{for(const xs of examples)await equivalent(xs,r.mapTo(undefined),r.map(()=>undefined))},
 A13: ()=>virtual(({cold,expectObservable,expectSubscriptions})=>{const src=cold('-a-b---|',{a:1,b:2}),i1=cold('--x--|',{x:10}),i2=cold('--x--|',{x:20});const f=x=>x===1?i1:i2;expectObservable(src.pipe(r.concatMap(f))).toBe('---a----b--|',{a:10,b:20});expectObservable(src.pipe(r.mergeMap(f,1))).toBe('---a----b--|',{a:10,b:20});expectSubscriptions(i1.subscriptions).toBe(['-^----!','-^----!']);expectSubscriptions(i2.subscriptions).toBe(['------^----!','------^----!'])}),
 A14: ()=>virtual(({cold,expectObservable})=>{const i1=cold('--x|',{x:1}),i2=cold('--x|',{x:2}),outer=cold('-a-b---|',{a:i1,b:i2});expectObservable(outer.pipe(r.concatAll())).toBe('---a--b|',{a:1,b:2});expectObservable(outer.pipe(r.mergeAll(1))).toBe('---a--b|',{a:1,b:2})}),
 A15: async()=>{const calls=[];const p=source=>{calls.push('p');return source.pipe(r.map(x=>x+1))};const q=source=>{calls.push('q');return source.pipe(r.filter(x=>x>2))};let opened=0;const source=r.defer(()=>{opened++;return r.of(1,2,3)});const description=compose(p,q)(source);assert.deepEqual(calls,['p','q']);assert.equal(opened,0);assert.deepEqual(await collect(description),[3,4]);assert.deepEqual(await collect(description),[3,4]);assert.equal(opened,2)} // local ordered-description witness only; upstream A15 adapter test remains authoritative
};
const counters = {
 C01: ()=>{const run=f=>{const source=new r.Subject(),inner=new r.Subject(),calls=[];const sub=source.pipe(f(v=>{calls.push(v);return inner})).subscribe();source.next(1);source.next(2);sub.unsubscribe();return calls};assert.deepEqual(run(f=>r.concatMap(f)),[1]);assert.deepEqual(run(f=>compose(r.map(f),r.concatAll())),[1,2])},
 C02: ()=>{const run=f=>{const source=new r.Subject(),inner=new r.Subject(),calls=[];const sub=source.pipe(f(v=>{calls.push(v);return inner})).subscribe();source.next(1);source.next(2);sub.unsubscribe();return calls};assert.deepEqual(run(f=>r.exhaustMap(f)),[1]);assert.deepEqual(run(f=>compose(r.map(f),r.exhaustAll())),[1,2])},
 C03: async()=>{const p=v=>v>0,q=(_,i)=>i===0;assert.deepEqual(await collect(r.of(0,1,2).pipe(r.filter(p),r.filter(q))),[1]);assert.deepEqual(await collect(r.of(0,1,2).pipe(r.filter((v,i)=>p(v)&&q(v,i)))),[])},
 C04: async()=>{const f=(s,v)=>s+v;await assert.rejects(collect(r.EMPTY.pipe(r.scan(f,0),r.last())),{name:'EmptyError'});assert.deepEqual(await collect(r.EMPTY.pipe(r.reduce(f,0))),[0])},
 C05: ()=>{const run=before=>{let calls=0;const source=new r.Subject(),f=r.map(v=>{calls++;return v});const shared=before?source.pipe(f,r.share()):source.pipe(r.share(),f);const a=shared.subscribe(),b=shared.subscribe();source.next(1);a.unsubscribe();b.unsubscribe();return calls};assert.equal(run(true),1);assert.equal(run(false),2)},
 C06: ()=>virtual(({cold,expectObservable,expectSubscriptions})=>{const a=cold('-x|'),b=cold('-x|');expectObservable(a.pipe(r.subscribeOn(r.asyncScheduler,3))).toBe('----x|');expectObservable(b.pipe(r.observeOn(r.asyncScheduler,3))).toBe('----x|');expectSubscriptions(a.subscriptions).toBe('---^-!');expectSubscriptions(b.subscriptions).toBe('^-!')}),
 C07: async()=>{assert.deepEqual(await collect(r.of(1).pipe(r.bufferWhen(()=>r.EMPTY))),[[1]]);let n=0;assert.deepEqual(await collect(r.of(1).pipe(r.windowWhen(()=>n++===0?r.EMPTY:r.NEVER),r.mergeMap(w=>w.pipe(r.toArray())))),[[],[1]])},
 C08: ()=>virtual(({cold,expectObservable})=>{const src=cold('-a-b---|'),f=v=>cold('----x|',{x:v});expectObservable(src.pipe(r.switchMap(f))).toBe('-------b|');expectObservable(src.pipe(r.concatMap(f))).toBe('-----a----b|')}),
 C09: async()=>{const err=Error('x');await assert.rejects(collect(r.throwError(()=>err).pipe(r.tap({error:()=>{}}))),e=>e===err);const n=await collect(r.throwError(()=>err).pipe(r.materialize()));assert.equal(n.length,1);assert.equal(n[0].kind,'E')},
 C10: async()=>{let attempts=0;const src=r.defer(()=>++attempts===1?r.throwError(()=>Error('x')):r.of(1));assert.deepEqual(await collect(src.pipe(r.retry(1))),[1]);attempts=0;await assert.rejects(collect(src.pipe(r.repeat(1))),/x/)},
 C11: async()=>{let opened=0;const src=r.defer(()=>{opened++;return r.EMPTY});assert.deepEqual(await collect(src.pipe(r.take(0))),[]);assert.equal(opened,0);await assert.rejects(collect(src.pipe(r.first())),{name:'EmptyError'});assert.equal(opened,1)},
 C12: async()=>{assert.deepEqual(await collect(r.of(1,2).pipe(r.map(x=>x+1),r.filter(x=>x%2===0))),[2]);assert.deepEqual(await collect(r.of(1,2).pipe(r.filter(x=>x%2===0),r.map(x=>x+1))),[3])}
};
for(const [id,check] of Object.entries({...laws,...counters}))test('CF02 upstream '+id+(id==='A15'?' (local analogue)':''),check);

test('CF02-X02: indexed map is not identity; value-only fusion is a restricted law',async()=>{
  assert.deepEqual(await collect(r.of(7,7).pipe(r.map((x,i)=>x+i))),[7,8]);
  assert.deepEqual(await collect(r.of(7,7)),[7,7]);
  const src=r.of(5,5);
  assert.deepEqual(await collect(src.pipe(r.map((x,i)=>x+i),r.map(x=>2*x))),[10,12]);
  assert.deepEqual(await collect(src.pipe(r.map(x=>2*x))),[10,10]);
});
test('CF02-X03: eager evaluation is not short-circuit predicate fusion',async()=>{
  const p=x=>x>0,q=x=>{if(x===0)throw Error('rejected input');return x%2===0};
  assert.deepEqual(await collect(r.of(0,1,2).pipe(r.filter(p),r.filter(q))),[2]);
  assert.deepEqual(await collect(r.of(0,1,2).pipe(r.filter(x=>p(x)&&q(x)))),[2]);
  await assert.rejects(collect(r.of(0,1,2).pipe(r.filter(x=>{const a=p(x),b=q(x);return a&&b}))),/rejected input/);
});
test('CF02-X04: filter and take change both notifications and upstream lifetime when reordered',()=>{
  virtual(({cold,expectObservable,expectSubscriptions})=>{
    const x=cold('-a-b-c-d-e-f-|',{a:1,b:2,c:3,d:4,e:5,f:6});
    expectObservable(x.pipe(r.filter(v=>v%2===0),r.take(3))).toBe('---b---d---(f|)',{b:2,d:4,f:6});
    expectObservable(x.pipe(r.take(3),r.filter(v=>v%2===0))).toBe('---b-|',{b:2});
    expectSubscriptions(x.subscriptions).toBe(['^----------!','^----!']);
  });
});
test('CF02-X06: associative concat is not a permutation law',async()=>{
  assert.deepEqual(await collect(r.concat(r.concat(r.of(1),r.of(2)),r.of(3))),[1,2,3]);
  assert.deepEqual(await collect(r.concat(r.of(1),r.concat(r.of(2),r.of(3)))),[1,2,3]);
  assert.deepEqual(await collect(r.concat(r.of(2),r.concat(r.of(1),r.of(3)))),[2,1,3]);
});
test('CF02-X07: captured constant and mutable value read are different',async()=>{
  let value=1;const a=r.of(0,0).pipe(r.mapTo(value)),b=r.of(0,0).pipe(r.map(()=>value));value=2;
  assert.deepEqual(await collect(a),[1,1]);assert.deepEqual(await collect(b),[2,2]);
});
test('CF02-X08: equal payloads do not imply a preserved causal boundary',()=>{
  const x=new r.BehaviorSubject({revision:1,value:0});
  const a=x.pipe(r.map(v=>({revision:v.revision,value:2*v.value})));
  const b=x.pipe(r.map(v=>({revision:v.revision,value:3*v.value})));
  const latest=[],coherent=[];
  const sub1=r.combineLatest([a,b]).subscribe(([l,r])=>latest.push([l.revision,r.revision,l.value+r.value]));
  const sub2=x.pipe(r.map(v=>[v.revision,v.revision,5*v.value])).subscribe(v=>coherent.push(v));
  x.next({revision:2,value:0});sub1.unsubscribe();sub2.unsubscribe();
  assert.deepEqual(latest,[[1,1,0],[2,1,0],[2,2,0]]);assert.deepEqual(coherent,[[1,1,0],[2,2,0]]);
});
test('CF02 prefix law: zero count does not connect even when nested, nonzero limit cancels',()=>{
  let opened=0,closed=0;const source=new r.Observable(s=>{opened++;for(let i=1;i<=5&&!s.closed;i++)s.next(i);return ()=>closed++});
  assert.deepEqual((()=>{const v=[];source.pipe(r.take(3),r.take(0)).subscribe(x=>v.push(x));return v})(),[]);
  assert.deepEqual([opened,closed],[0,0]);
  const v=[];source.pipe(r.take(3),r.take(2)).subscribe(x=>v.push(x));assert.deepEqual(v,[1,2]);assert.deepEqual([opened,closed],[1,1]);
});

/** CF-05: finite, declared observation profiles. No workflow execution or rewrite. */
import type { Level } from './composition.js';
export type { Level };
export type Scalar = string | number | boolean | null;
export type Cause = Readonly<{role:string; revision:string}>;
export type Event =
  | Readonly<{kind:'next'; at:number; boundary:string; value:Scalar; causes?:readonly Cause[]}>
  | Readonly<{kind:'complete'; at:number; boundary:string}>
  | Readonly<{kind:'error'; at:number; boundary:string; error:string}>
  | Readonly<{kind:'effect'; at:number; name:string; value:Scalar}>;
export type Connection = Readonly<{role:string; occurrence:number; openedAt:number; closedAt:number|null}>;
export type CausalRequirement = Readonly<{boundary:string; roles:readonly string[]}>;
/** The ID pins the comparison contract; scenario pins the supplied environment. */
export type Scope = Readonly<{
  id:string; scenario:string; horizon:number; level:Level; causal?:CausalRequirement;
}>;
export type Trace = Readonly<{
  scopeId:string; scenario:string; horizon:number;
  capturedThrough:Level; completeCapture:boolean;
  events:readonly Event[]; connections?:readonly Connection[];
}>;
type Token = readonly unknown[];
type Lane = 'notifications'|'connections'|'effects';
export type Projection = Readonly<{
  notifications:readonly Token[];
  connections:readonly Token[];
  effects:readonly Token[];
}>;
type Projected = Readonly<{kind:'projected'; projection:Projection}> |
  Readonly<{kind:'inconclusive';reason:string}>;
type Difference = Readonly<{lane:Lane;index:number;left:Token|null;right:Token|null}>;
export type Comparison =
  | Readonly<{kind:'match-in-scope'}>
  | Readonly<{kind:'mismatch';difference:Difference}>
  | Readonly<{kind:'inconclusive';side:'left'|'right';reason:string}>;
export type SetComparison =
  | Readonly<{kind:'classified-recorded-sets'; relation:'equal'|'left-proper-subset'|'right-proper-subset'|'incomparable';leftOnly:readonly number[];rightOnly:readonly number[];leftDistinct:number;rightDistinct:number}>
  | Readonly<{kind:'inconclusive';side:'left'|'right';reason:string}>;
const rank:Record<Level,number>={V:0,N:1,L:2,E:3};
const isLevel=(v:unknown):v is Level=>v==='V'||v==='N'||v==='L'||v==='E';
const record=(v:unknown):v is Record<string,unknown>=>typeof v==='object'&&v!==null&&!Array.isArray(v);
const label=(v:unknown):v is string=>typeof v==='string'&&v.trim().length>0;
const time=(v:unknown):v is number=>typeof v==='number'&&Number.isSafeInteger(v)&&v>=0&&!Object.is(v,-0);
const scalar=(v:unknown):v is Scalar=>v===null||typeof v==='string'||typeof v==='boolean'||
  (typeof v==='number'&&Number.isFinite(v)&&!Object.is(v,-0));
const compareText=(a:string,b:string)=>a<b?-1:a>b?1:0;
const missing=(reason:string):Projected=>({kind:'inconclusive',reason});
const key=(x:unknown)=>JSON.stringify(x);

/** Structural checks for ordinary JSON-shaped records. Truth of capture/provenance is external evidence. */
export const projectTrace=(scope:Scope,trace:unknown):Projected=>{
  if(!label(scope.id)||!label(scope.scenario)||!time(scope.horizon)||!isLevel(scope.level))return missing('Invalid scope');
  if(scope.causal&&(!label(scope.causal.boundary)||!Array.isArray(scope.causal.roles)||!scope.causal.roles.length||
    !scope.causal.roles.every(label)||new Set(scope.causal.roles).size!==scope.causal.roles.length))return missing('Invalid causal requirement');
  if(!record(trace)||trace.scopeId!==scope.id||trace.scenario!==scope.scenario||trace.horizon!==scope.horizon)
    return missing('Scope, environment or horizon mismatch');
  if(trace.completeCapture!==true||!isLevel(trace.capturedThrough)||rank[trace.capturedThrough]<rank[scope.level])
    return missing('Incomplete capture at requested observation level');
  if(!Array.isArray(trace.events))return missing('Missing events');
  const notifications:Token[]=[],connections:Token[]=[],effects:Token[]=[];
  let previous=-1;
  const terminated=new Set<string>();
  for(const e of trace.events as unknown[]){
    if(!record(e)||!time(e.at)||e.at<previous||e.at>scope.horizon)return missing('Invalid event time or order');
    previous=e.at;
    if(e.kind==='effect'){
      if(!label(e.name)||!scalar(e.value))return missing('Invalid effect');
      if(scope.level==='E')effects.push(['effect',e.at,e.name,e.value]);
      continue;
    }
    if(!label(e.boundary)||terminated.has(e.boundary))return missing('Invalid boundary or post-terminal notification');
    let n:Token|null=null;
    if(e.kind==='next'){
      if(!scalar(e.value))return missing('Unsupported payload; normalize explicitly');
      const causes:Token[]=[];
      if(scope.causal?.boundary===e.boundary){
        if(!Array.isArray(e.causes))return missing('Required causal provenance missing');
        const byRole=new Map<string,string>();
        for(const c of e.causes as unknown[]){
          if(!record(c)||!label(c.role)||!label(c.revision)||byRole.has(c.role))return missing('Invalid or duplicate causal role');
          byRole.set(c.role,c.revision);
        }
        for(const role of [...scope.causal.roles].sort(compareText)){
          const revision=byRole.get(role);
          if(revision===undefined)return missing('Required causal role missing: '+role);
          causes.push([role,revision]);
        }
      }
      n=scope.level==='V'?[e.boundary,e.value,causes]:['next',e.at,e.boundary,e.value,causes];
    }else if(e.kind==='complete'||e.kind==='error'){
      if(e.kind==='error'&&!label(e.error))return missing('Error requires normalized nonempty code');
      terminated.add(e.boundary);
      if(scope.level!=='V')n=e.kind==='complete'?['complete',e.at,e.boundary]:['error',e.at,e.boundary,e.error];
    }else return missing('Unknown event kind');
    if(n){notifications.push(n);if(scope.level==='E')effects.push(n);}
  }
  if(rank[scope.level]>=rank.L){
    if(!Array.isArray(trace.connections))return missing('Missing connection capture');
    const ids=new Set<string>();const rows:Connection[]=[];
    for(const c of trace.connections as unknown[]){
      if(!record(c)||!label(c.role)||!time(c.occurrence)||c.occurrence===0||!time(c.openedAt)||c.openedAt>scope.horizon||
        !(c.closedAt===null||(time(c.closedAt)&&c.closedAt>=c.openedAt&&c.closedAt<=scope.horizon)))
        return missing('Invalid connection interval');
      const id=key([c.role,c.occurrence]);
      if(ids.has(id))return missing('Duplicate connection occurrence');
      ids.add(id);
      rows.push({role:c.role,occurrence:c.occurrence,openedAt:c.openedAt,closedAt:c.closedAt});
    }
    rows.sort((a,b)=>compareText(a.role,b.role)||a.occurrence-b.occurrence);
    for(const c of rows)connections.push([c.role,c.occurrence,c.openedAt,c.closedAt]);
  }
  return {kind:'projected',projection:{notifications,connections,effects}};
};
export const compareTraces=(scope:Scope,left:unknown,right:unknown):Comparison=>{
  const l=projectTrace(scope,left);if(l.kind==='inconclusive')return {...l,side:'left'};
  const r=projectTrace(scope,right);if(r.kind==='inconclusive')return {...r,side:'right'};
  for(const lane of ['notifications','connections','effects'] as const){
    const a=l.projection[lane],b=r.projection[lane];
    for(let i=0;i<Math.max(a.length,b.length);i++){
      if(key(a[i])!==key(b[i]))return {kind:'mismatch',difference:{lane,index:i,left:a[i]??null,right:b[i]??null}};
    }
  }
  return {kind:'match-in-scope'};
};
/** Set inclusion of observed finite projections, NOT certification of enumeration completeness. */
export const compareBehaviorSets=(scope:Scope,left:readonly unknown[],right:readonly unknown[]):SetComparison=>{
  const sets:Map<string,number>[]=[];
  for(const [side,items] of [['left',left],['right',right]] as const){
    if(!Array.isArray(items)||items.length===0)return {kind:'inconclusive',side,reason:'No recorded behavior set'};
    const seen=new Map<string,number>();
    for(const [i,trace] of items.entries()){
      const p=projectTrace(scope,trace);
      if(p.kind==='inconclusive')return {kind:'inconclusive',side,reason:'Trace '+i+': '+p.reason};
      const k=key(p.projection);if(!seen.has(k))seen.set(k,i);
    }
    sets.push(seen);
  }
  const [a,b]=sets;
  const leftOnly=[...a].filter(([k])=>!b.has(k)).map(([,i])=>i);
  const rightOnly=[...b].filter(([k])=>!a.has(k)).map(([,i])=>i);
  const relation=leftOnly.length?(rightOnly.length?'incomparable':'right-proper-subset'):(rightOnly.length?'left-proper-subset':'equal');
  return {kind:'classified-recorded-sets',relation,leftOnly,rightOnly,leftDistinct:a.size,rightDistinct:b.size};
};

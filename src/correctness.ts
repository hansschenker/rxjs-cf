/** CF-06: finite obligation verification; no execution, proof search or implicit acceptance. */
import {projectTrace,compareTraces,type Trace,type Scope,type Scalar,type Connection,type Level} from './equivalence.js';

export type Rule=Readonly<{id:string;description:string}>;
type Base=Readonly<{id:string;rule:string}>;
type Window=Readonly<{from:number;through:number}>;
type Terminal=Readonly<{kind:'complete';at:number}>|Readonly<{kind:'error';at:number;error:string}>;
export type Obligation=Base & (
  | Readonly<{kind:'allowed-traces';level:Level;allowed:readonly Trace[]}>
  | (Window & Readonly<{kind:'next-count';boundary:string;count:number}>)
  | Readonly<{kind:'response';trigger:Readonly<{name:string;at:number;value:Scalar}>;boundary:string;value:Scalar;deadline:number}>
  | Readonly<{kind:'terminal';boundary:string;expected:Terminal|null}>
  | Readonly<{kind:'connections';role:string;expected:readonly Connection[]}>
  | (Window & Readonly<{kind:'effect-count';name:string;count:number;value?:Scalar}>)
  | Readonly<{kind:'same-revision';boundary:string}>
);
export type Case=Readonly<{id:string;scope:Scope;assumptions:readonly string[];obligations:readonly Obligation[]}>;
export type Contract=Readonly<{id:string;target:string;rules:readonly Rule[];cases:readonly Case[]}>;
type Status='passed'|'failed'|'inconclusive';
export type ObligationResult=Readonly<{id:string;rule:string;status:Status;detail:string;witness?:unknown}>;
export type CaseResult=Readonly<{id:string;status:Status;results:readonly ObligationResult[];evidenceRef?:string}>;
export type Report=Readonly<{
  kind:'passed-declared-checks'|'rejected'|'inconclusive';contractId:string;candidate:string;
  reasons:readonly string[];cases:readonly CaseResult[];
  coverage:Readonly<{requiredCases:number;passedCases:number;requiredObligations:number;passedObligations:number}>;
}>;

const rank:Record<Level,number>={V:0,N:1,L:2,E:3};
const label=(x:unknown):x is string=>typeof x==='string'&&x.trim().length>0;
const integer=(x:unknown):x is number=>typeof x==='number'&&Number.isSafeInteger(x)&&x>=0&&!Object.is(x,-0);
const scalar=(x:unknown):x is Scalar=>x===null||typeof x==='string'||typeof x==='boolean'||(typeof x==='number'&&Number.isFinite(x)&&!Object.is(x,-0));
const record=(x:unknown):x is Record<string,unknown>=>typeof x==='object'&&x!==null&&!Array.isArray(x);
const level=(x:unknown):x is Level=>x==='V'||x==='N'||x==='L'||x==='E';
const unique=(xs:readonly string[])=>xs.every(label)&&new Set(xs).size===xs.length;
const result=(o:Obligation,status:Status,detail:string,witness?:unknown):ObligationResult=>
  ({id:o.id,rule:o.rule,status,detail,...(witness===undefined?{}:{witness})});
const statusOf=(xs:readonly {status:Status}[]):Status=>
  xs.some(x=>x.status==='failed')?'failed':xs.length>0&&xs.every(x=>x.status==='passed')?'passed':'inconclusive';
const intervalKey=(c:Connection)=>[c.role,c.occurrence,c.openedAt,c.closedAt];
const normalized=(xs:readonly Connection[])=>[...xs].sort((a,b)=>a.occurrence-b.occurrence).map(intervalKey);

/** A reviewed, typed contract is trusted as the specification; validate its finite profile before use. */
const contractErrors=(c:Contract):string[]=>{
  const errors:string[]=[];
  if(!label(c.id)||c.target!=='rxjs@7.8.2')errors.push('Missing contract identity or unsupported target');
  if(!Array.isArray(c.rules)||!c.rules.length||!unique(c.rules.map(r=>r.id))||!c.rules.every(r=>label(r.description)))
    errors.push('Nonempty unique requirements with descriptions required');
  if(!Array.isArray(c.cases)||!c.cases.length||!unique(c.cases.map(s=>s.id)))return [...errors,'Nonempty unique case IDs required'];
  const mapped=new Set<string>(),ids=new Set<string>();
  for(const s of c.cases as readonly Case[]){
    const bad=(message:string)=>errors.push(s.id+': '+message);
    if(!s.scope||!label(s.scope.id)||s.scope.scenario!==s.id||!level(s.scope.level)||!integer(s.scope.horizon)){
      bad('Invalid scenario scope');continue;
    }
    if(!Array.isArray(s.assumptions)||!s.assumptions.length||!unique(s.assumptions))bad('Nonempty unique assumption IDs required');
    if(!Array.isArray(s.obligations)||!s.obligations.length){bad('No obligations');continue;}
    for(const o of s.obligations as readonly Obligation[]){
      if(!label(o.id)||ids.has(o.id))bad('Duplicate/invalid obligation ID: '+o.id);ids.add(o.id);
      if(!c.rules.some(r=>r.id===o.rule))bad('Unknown rule '+o.rule);else mapped.add(o.rule);
      const min:Level=o.kind==='allowed-traces'?o.level:o.kind==='connections'?'L':o.kind==='effect-count'||o.kind==='response'?'E':'N';
      if(!level(min)||rank[min]>rank[s.scope.level])bad('Insufficient declared observation level: '+o.id);
      switch(o.kind){
        case 'allowed-traces':
          if(!Array.isArray(o.allowed)||!o.allowed.length||o.allowed.some((t:Trace)=>projectTrace({...s.scope,level:o.level},t).kind!=='projected'))
            bad('Nonempty valid allowed observations required: '+o.id);
          break;
        case 'next-count':case 'effect-count':
          if(!integer(o.from)||!integer(o.through)||o.through<o.from||!integer(o.count)||!label(o.kind==='next-count'?o.boundary:o.name))
            bad('Invalid count/window: '+o.id);
          if(o.kind==='effect-count'&&o.value!==undefined&&!scalar(o.value))bad('Invalid effect value: '+o.id);
          break;
        case 'response':
          if(!o.trigger||!label(o.trigger.name)||!integer(o.trigger.at)||!scalar(o.trigger.value)||!integer(o.deadline)||
            o.deadline<o.trigger.at||!label(o.boundary)||!scalar(o.value))bad('Invalid response obligation: '+o.id);
          break;
        case 'terminal':
          if(!label(o.boundary)||(o.expected!==null&&(!o.expected||!integer(o.expected.at)||
            (o.expected.kind!=='complete'&&(o.expected.kind!=='error'||!label(o.expected.error))))))bad('Invalid terminal obligation: '+o.id);
          break;
        case 'connections':
          if(!label(o.role)||!Array.isArray(o.expected)||o.expected.some((x:Connection)=>x.role!==o.role)||
            projectTrace({...s.scope,level:'L'},{scopeId:s.scope.id,scenario:s.id,horizon:s.scope.horizon,capturedThrough:'L',completeCapture:true,events:[],connections:o.expected}).kind!=='projected')
            bad('Invalid expected connection intervals: '+o.id);
          break;
        case 'same-revision':
          if(!s.scope.causal||s.scope.causal.boundary!==o.boundary||!Array.isArray(s.scope.causal.roles)||s.scope.causal.roles.length<2||
            !unique(s.scope.causal.roles))bad('At least two named causal roles required: '+o.id);
          break;
        default:bad('Unsupported obligation kind');
      }
    }
  }
  for(const r of c.rules)if(!mapped.has(r.id))errors.push('Unmapped business rule: '+r.id);
  return errors;
};
const evaluate=(s:Case,o:Obligation,t:Trace):ObligationResult=>{
  const pass=(detail:string)=>result(o,'passed',detail);
  const fail=(detail:string,witness?:unknown)=>result(o,'failed',detail,witness);
  const block=(detail:string)=>result(o,'inconclusive',detail);
  switch(o.kind){
    case 'allowed-traces':{
      const comparisons=o.allowed.map(a=>compareTraces({...s.scope,level:o.level},t,a));
      if(comparisons.some(c=>c.kind==='match-in-scope'))return pass('Recorded projection is in declared allowed set');
      if(comparisons.some(c=>c.kind==='inconclusive'))return block('Allowed observation comparison incomplete');
      return fail('Recorded projection is not in declared allowed set',comparisons);
    }
    case 'next-count':case 'effect-count':{
      if(o.through>t.horizon)return block('Observation window exceeds capture horizon');
      const matches=t.events.filter(e=>e.at>=o.from&&e.at<=o.through&&
        (o.kind==='next-count'?e.kind==='next'&&e.boundary===o.boundary:e.kind==='effect'&&e.name===o.name&&(o.value===undefined||e.value===o.value)));
      return matches.length===o.count?pass('Exact count '+o.count+' in declared window'):
        fail('Expected count '+o.count+', observed '+matches.length,matches);
    }
    case 'response':{
      if(o.deadline>t.horizon)return block('Response deadline outside capture horizon');
      const triggers=t.events.filter(e=>e.kind==='effect'&&e.name===o.trigger.name&&e.at===o.trigger.at&&e.value===o.trigger.value);
      if(triggers.length!==1)return block('Declared external trigger not uniquely observed');
      const triggerIndex=t.events.indexOf(triggers[0]);
      const found=t.events.slice(triggerIndex+1).find(e=>e.kind==='next'&&e.boundary===o.boundary&&e.value===o.value&&e.at<=o.deadline);
      return found?pass('Required response observed by deadline'):fail('No required response by deadline',{trigger:o.trigger,deadline:o.deadline});
    }
    case 'terminal':{
      if(o.expected&&o.expected.at>t.horizon)return block('Required terminal beyond capture horizon');
      const actual=t.events.find(e=>(e.kind==='complete'||e.kind==='error')&&e.boundary===o.boundary);
      if(o.expected===null)return actual?fail('Unexpected terminal notification',actual):pass('No terminal through declared horizon');
      const x=o.expected;
      return actual&&actual.kind===x.kind&&actual.at===x.at&&(x.kind!=='error'||(actual.kind==='error'&&actual.error===x.error))
        ?pass('Required terminal observed'):fail('Terminal mismatch',actual??null);
    }
    case 'connections':{
      const actual=t.connections!.filter(c=>c.role===o.role);
      return JSON.stringify(normalized(actual))===JSON.stringify(normalized(o.expected))
        ?pass('Named connection intervals match'):fail('Named connection intervals differ',{expected:o.expected,actual});
    }
    case 'same-revision':{
      const roles=s.scope.causal!.roles;
      for(const e of t.events){
        if(e.kind!=='next'||e.boundary!==o.boundary)continue;
        const revisions=roles.map(r=>e.causes!.find(c=>c.role===r)!.revision);
        if(new Set(revisions).size!==1)return fail('Mixed causal revisions',e);
      }
      return pass('Every observed next satisfies same-revision safety; progress is separate');
    }
  }
};

/**
 * One independently captured execution per required deterministic scenario.
 * IDs and evidence refs bind claims; their truth/authenticity is not established here.
 * Missing, violated or unknown assumptions cannot certify a case.
 */
export const verifySuite=(contract:Contract,candidate:string,evidence:unknown):Report=>{
  const reasons=contractErrors(contract);
  const requiredObligations=contract.cases.reduce((n,c)=>n+c.obligations.length,0);
  const make=(kind:Report['kind'],cases:readonly CaseResult[]):Report=>({
    kind,contractId:contract.id,candidate,reasons,cases,
    coverage:{requiredCases:contract.cases.length,passedCases:cases.filter(c=>c.status==='passed').length,
      requiredObligations,passedObligations:cases.flatMap(c=>c.results).filter(r=>r.status==='passed').length}
  });
  if(!label(candidate))reasons.push('Missing candidate identity');
  if(reasons.length)return make('inconclusive',[]);
  if(!record(evidence)||evidence.contractId!==contract.id||evidence.candidate!==candidate||!Array.isArray(evidence.records)){
    reasons.push('Evidence identity or record array mismatch');return make('inconclusive',[]);
  }
  const records=new Map<string,Record<string,unknown>>();
  for(const e of evidence.records as unknown[]){
    if(!record(e)||!label(e.caseId)||!contract.cases.some(c=>c.id===e.caseId)||records.has(e.caseId)){
      reasons.push('Unknown, duplicate or malformed case evidence');return make('inconclusive',[]);
    }
    records.set(e.caseId,e);
  }
  const cases:CaseResult[]=contract.cases.map(s=>{
    const e=records.get(s.id);
    const blocked=(why:string):CaseResult=>({id:s.id,status:'inconclusive',results:s.obligations.map(o=>result(o,'inconclusive',why))});
    if(!e||!label(e.ref)||!Array.isArray(e.assumptions))return blocked('Missing case capture/evidence reference');
    const seen=new Map<string,Record<string,unknown>>();
    for(const a of e.assumptions as unknown[]){
      if(!record(a)||!label(a.id)||!s.assumptions.includes(a.id)||seen.has(a.id))return blocked('Malformed, duplicate or unknown assumption');
      seen.set(a.id,a);
    }
    for(const id of s.assumptions){
      const a=seen.get(id);
      if(!a||a.status!=='confirmed'||!label(a.ref))return blocked('Assumption not evidenced: '+id);
    }
    const p=projectTrace(s.scope,e.trace);
    if(p.kind==='inconclusive')return blocked('Capture not usable: '+p.reason);
    const results=s.obligations.map(o=>evaluate(s,o,e.trace as Trace));
    return {id:s.id,status:statusOf(results),results,evidenceRef:e.ref};
  });
  const status=statusOf(cases);
  return make(status==='failed'?'rejected':status==='passed'?'passed-declared-checks':'inconclusive',cases);
};

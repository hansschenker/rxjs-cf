/** CF-02: description composition and review-only law assessment. */
export type Level = 'V' | 'N' | 'L' | 'E';
export type Mode = 'structural' | 'candidate-rewrite' | 'native-specialization' | 'construction-only';
export type Law = Readonly<{id:string; maxLevel:Level; mode:Mode; required:readonly string[]}>;
export type Catalogue = Readonly<{target:string; conditions:Readonly<Record<string,string>>; laws:readonly Law[]}>;
type Status = 'confirmed' | 'violated' | 'unknown';
type Evidence = Readonly<{condition:string; status:Status; ref?:string}>;
type Assessment =
  | Readonly<{kind:'invalid'; reason:string}>
  | Readonly<{kind:'blocked'; lawId:string; reasons:readonly string[]}>
  | Readonly<{kind:'eligible-for-review'; lawId:string; mode:Mode; level:Level; evidenceRefs:readonly string[]}>;
const rank: Record<Level,number> = {V:0,N:1,L:2,E:3};
const isLevel = (x:unknown): x is Level => x==='V'||x==='N'||x==='L'||x==='E';
const record = (x:unknown): x is Record<string,unknown> => typeof x==='object'&&x!==null&&!Array.isArray(x);
const invalid = (reason:string): Assessment => ({kind:'invalid',reason});

/**
 * Trusted, version-pinned catalogue; untrusted request data is checked structurally.
 * The evidence references are declarations, not independently authenticated proofs.
 * No function inspection, law execution, graph rewrite or subscription occurs.
 */
export const assessLaw = (catalogue:Catalogue, request:unknown): Assessment => {
  if (!record(request) || typeof request.lawId!=='string' || !isLevel(request.level) || !Array.isArray(request.evidence)) return invalid('Expected lawId, level and evidence array');
  const law=catalogue.laws.find(l=>l.id===request.lawId);
  if (!law) return invalid('Unknown law');
  if (request.target!==catalogue.target) return invalid('Target version mismatch');
  const found=new Map<string,Evidence>();
  for(const item of request.evidence as unknown[]){
    if(!record(item)||typeof item.condition!=='string'||!law.required.includes(item.condition))return invalid('Unknown or irrelevant condition');
    const status=item.status;
    if(status!=='confirmed'&&status!=='violated'&&status!=='unknown')return invalid('Invalid evidence status');
    if(found.has(item.condition))return invalid('Duplicate condition evidence');
    if((status==='confirmed'||status==='violated')&&(typeof item.ref!=='string'||item.ref.trim()===''))return invalid('Evidence reference required');
    found.set(item.condition,{condition:item.condition,status,ref:typeof item.ref==='string'?item.ref:undefined});
  }
  const reasons:string[]=[];
  if(rank[request.level]>rank[law.maxLevel])reasons.push('Observation level exceeds supported scope: '+law.maxLevel);
  for(const condition of law.required){
    const evidence=found.get(condition);
    if(!evidence||evidence.status!=='confirmed')reasons.push(condition+': '+(evidence?.status??'missing'));
  }
  return reasons.length
    ? {kind:'blocked',lawId:law.id,reasons}
    : {kind:'eligible-for-review',lawId:law.id,mode:law.mode,level:request.level,evidenceRefs:law.required.map(k=>found.get(k)!.ref!)};
};

export const identity = <T>(value:T):T => value;
export const then = <A,B,C>(first:(input:A)=>B,second:(input:B)=>C):((input:A)=>C) =>
  input=>second(first(input));
export const isSafeCount = (value:unknown):value is number =>
  typeof value==='number'&&Number.isSafeInteger(value)&&value>=0;
export const safeCountSum = (a:unknown,b:unknown):number|undefined =>
  isSafeCount(a)&&isSafeCount(b)&&Number.isSafeInteger(a+b)?a+b:undefined;

/** Restricted reference algebra: pure deterministic finite-word transducers. */
export type Transition<S,O> = Readonly<{state:S; outputs:readonly O[]}>;
export type Machine<S,I,O> = Readonly<{initial:()=>S;step:(state:S,input:I)=>Transition<S,O>}>;
export const runWord = <S,I,O>(machine:Machine<S,I,O>, state:S, inputs:readonly I[]):Transition<S,O> => {
  let current=state;const outputs:O[]=[];
  for(const input of inputs){const next=machine.step(current,input);current=next.state;outputs.push(...next.outputs);}
  return {state:current,outputs};
};
export const cascade = <S,Q,I,M,O>(left:Machine<S,I,M>,right:Machine<Q,M,O>):Machine<readonly [S,Q],I,O> => ({
  initial:()=>[left.initial(),right.initial()] as const,
  step:([s,q],input)=>{
    const a=left.step(s,input);
    const b=runWord(right,q,a.outputs);
    return {state:[a.state,b.state] as const,outputs:b.outputs};
  }
});
export const passThrough = <I>():Machine<null,I,I>=>({
  initial:()=>null,
  step:(_,input)=>({state:null,outputs:[input]})
});

/** CF-04: pure sampled regulation and subscription-feedback reference profiles. */
export type Heating = 'on' | 'off';
export type Disturbance = -1 | 0 | 1;
export type Lag = 0 | 1;
export type ThermalState = Readonly<{
  sample:number;
  temperature:number;
  command:Heating;
  applied:Heating;
}>;
export const band = Object.freeze({lower:19,upper:21,min:17,max:23});
const integer=(x:number,label:string):number=>{
  if(!Number.isSafeInteger(x))throw new RangeError(label+' must be a safe integer');
  return x;
};
const validHeating=(x:Heating):void=>{
  if(x!=='on'&&x!=='off')throw new RangeError('invalid heating mode');
};
export const initialThermal=(temperature:number,previous:Heating='off'):ThermalState=>{
  integer(temperature,'temperature');validHeating(previous);
  return {sample:0,temperature,command:previous,applied:previous};
};
/** Command computed from measured temperature; memory inside the hysteresis band. */
export const decideHeating=(temperature:number,previous:Heating):Heating=>{
  integer(temperature,'temperature');validHeating(previous);
  return temperature<=band.lower?'on':temperature>=band.upper?'off':previous;
};
/**
 * One simulated sample interval. Observe temperature, compute a command, apply
 * either that command (lag 0) or the previous one (lag 1), then advance the plant.
 * Each source emission represents one interval; no real clock or actuator here.
 */
export const stepThermal=(state:ThermalState,w:Disturbance,lag:Lag=0):ThermalState=>{
  if(w!==-1&&w!==0&&w!==1)throw new RangeError('disturbance outside profile');
  if(lag!==0&&lag!==1)throw new RangeError('unsupported lag');
  const command=decideHeating(state.temperature,state.command);
  const applied=lag===0?command:state.command;
  return {sample:integer(state.sample+1,'sample'),temperature:integer(state.temperature+(applied==='on'?2:-2)+w,'next temperature'),command,applied};
};
export const inBand=(temperature:number):boolean=>temperature>=band.min&&temperature<=band.max;
export const distanceToBand=(temperature:number):number=>Math.max(band.min-temperature,0,temperature-band.max);

/** Numeric retry/repeat only; no delayed/resetOnSuccess/notifier profiles. */
export type FeedbackPolicy=Readonly<{kind:'retry'|'repeat';count:number}>;
export type FeedbackState=Readonly<{
  policy:FeedbackPolicy;
  phase:'idle'|'active'|'closed';
  attempts:number;
  active:number|null;
}>;
export type FeedbackEvent<T>=
  | Readonly<{kind:'connect'}>
  | Readonly<{kind:'cancel'}>
  | Readonly<{kind:'next';token:number;value:T}>
  | Readonly<{kind:'complete';token:number}>
  | Readonly<{kind:'error';token:number;error:string}>;
export type FeedbackAction<T>=
  | Readonly<{kind:'open'|'close';token:number}>
  | Readonly<{kind:'next';token:number;value:T}>
  | Readonly<{kind:'complete'}>
  | Readonly<{kind:'error';error:string}>;
export type FeedbackTransition<T>=Readonly<{state:FeedbackState;actions:readonly FeedbackAction<T>[]}>;
export const initialFeedback=(policy:FeedbackPolicy):FeedbackState=>{
  if((policy.kind!=='retry'&&policy.kind!=='repeat')||!Number.isSafeInteger(policy.count)||policy.count<0||
    (policy.kind==='retry'&&policy.count===Number.MAX_SAFE_INTEGER))throw new RangeError('unsupported finite feedback budget');
  return {policy:{...policy},phase:'idle',attempts:0,active:null};
};
/** A fresh token names a new logical subscription, not necessarily a new producer. */
export const stepFeedback=<T>(state:FeedbackState,event:FeedbackEvent<T>):FeedbackTransition<T>=>{
  const actions:FeedbackAction<T>[]=[];
  if(state.phase==='closed')return {state,actions};
  const finish=():FeedbackState=>({...state,phase:'closed',active:null});
  const open=():FeedbackState=>{
    const token=state.attempts+1;actions.push({kind:'open',token});
    return {...state,phase:'active',attempts:token,active:token};
  };
  if(event.kind==='cancel'){
    if(state.active!==null)actions.push({kind:'close',token:state.active});
    return {state:finish(),actions};
  }
  if(event.kind==='connect'){
    if(state.phase!=='idle')return {state,actions};
    if(state.policy.kind==='repeat'&&state.policy.count===0){
      actions.push({kind:'complete'});return {state:finish(),actions};
    }
    return {state:open(),actions};
  }
  if(state.phase!=='active'||state.active!==event.token)return {state,actions};
  if(event.kind==='next'){
    actions.push({kind:'next',token:event.token,value:event.value});
    return {state,actions};
  }
  actions.push({kind:'close',token:event.token});
  const restart=event.kind==='error'
    ? state.policy.kind==='retry'&&state.attempts<=state.policy.count
    : state.policy.kind==='repeat'&&state.attempts<state.policy.count;
  if(restart)return {state:open(),actions};
  actions.push(event.kind==='error'?{kind:'error',error:event.error}:{kind:'complete'});
  return {state:finish(),actions};
};

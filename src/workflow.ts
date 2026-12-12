/** CF-03: scoped global macro-step model, not an RxJS interpreter. */
export type Pending = Readonly<{token:number; query:string; due:number}>;
export type Inner = Readonly<{token:number; query:string}>;
export type Session = Readonly<{
  generation:number;
  clients:readonly number[];
  sourceOpen:boolean;
  pending:Pending|null;
  inner:Inner|null;
  last:string|null;
}>;
export type WorkflowState = Readonly<{
  time:number; dueTime:number; generation:number; serial:number; session:Session|null;
}>;
type Timed = Readonly<{at:number}>;
export type Event = Timed & (
  | Readonly<{kind:'connect'}>
  | Readonly<{kind:'disconnect'; client:number}>
  | Readonly<{kind:'source-next'; generation:number; query:string}>
  | Readonly<{kind:'source-complete'; generation:number}>
  | Readonly<{kind:'source-error'; generation:number; error:string}>
  | Readonly<{kind:'timer-due'; generation:number; token:number}>
  | Readonly<{kind:'inner-next'; generation:number; token:number; value:string}>
  | Readonly<{kind:'inner-complete'; generation:number; token:number}>
  | Readonly<{kind:'inner-error'; generation:number; token:number; error:string}>
);
type Generation = Readonly<{generation:number}>;
export type Action = Generation & (
  | Readonly<{kind:'attach'|'detach'; client:number}>
  | Readonly<{kind:'source-open'|'source-close'}>
  | Readonly<{kind:'timer-arm'; token:number; query:string; due:number}>
  | Readonly<{kind:'timer-clear'; token:number}>
  | Readonly<{kind:'inner-open'; token:number; query:string}>
  | Readonly<{kind:'inner-close'; token:number}>
  | Readonly<{kind:'next'; client:number; token:number; value:string}>
  | Readonly<{kind:'complete'; client:number}>
  | Readonly<{kind:'error'; client:number; error:string}>
);
export type Transition = Readonly<{state:WorkflowState;actions:readonly Action[]}>;
export const initialWorkflow = (dueTime:number):WorkflowState => {
  if(!Number.isSafeInteger(dueTime)||dueTime<=0) throw new RangeError('positive safe integer dueTime required');
  return {time:0,dueTime,generation:0,serial:0,session:null};
};

/**
 * Pure stable-state transition for trusted typed input events.
 * A timer token is a logical silence obligation, not a native scheduler action.
 * Inner-open is a reservation/request, not evidence that projection succeeded.
 * Commands are ordered logical transitions; physical teardown micro-order is excluded.
 */
export const stepWorkflow = (state:WorkflowState,event:Event):Transition => {
  if(!Number.isSafeInteger(event.at)||event.at<state.time)throw new RangeError('nondecreasing safe integer time required');
  let generation=state.generation,serial=state.serial,s=state.session;
  const actions:Action[]=[];
  const allocate=()=>{if(serial===Number.MAX_SAFE_INTEGER)throw new RangeError('identity exhausted');return ++serial;};
  const clearTimer=()=>{
    if(s?.pending){actions.push({kind:'timer-clear',generation:s.generation,token:s.pending.token});s={...s,pending:null};}
  };
  const closeInner=()=>{
    if(s?.inner){actions.push({kind:'inner-close',generation:s.generation,token:s.inner.token});s={...s,inner:null};}
  };
  const closeSource=()=>{
    if(s?.sourceOpen){actions.push({kind:'source-close',generation:s.generation});s={...s,sourceOpen:false};}
  };
  const startInner=(query:string)=>{
    if(!s)return;
    closeInner();
    const token=allocate();
    s={...s!,inner:{token,query}};
    actions.push({kind:'inner-open',generation:s.generation,token,query});
  };
  const finish=(kind:'cancel'|'complete'|'error',error='')=>{
    if(!s)return;
    closeSource();clearTimer();closeInner();
    if(kind!=='cancel')for(const client of s!.clients){
      actions.push(kind==='error'?{kind:'error',generation:s!.generation,client,error}:{kind:'complete',generation:s!.generation,client});
    }
    s=null;
  };
  const completeIfDone=()=>{
    if(s&&!s.sourceOpen&&!s.pending&&!s.inner)finish('complete');
  };
  if(event.kind==='connect'){
    const client=allocate();
    if(s){
      s={...s,clients:[...s.clients,client]};
      actions.push({kind:'attach',generation:s.generation,client});
    }else{
      if(generation===Number.MAX_SAFE_INTEGER)throw new RangeError('generation exhausted');
      generation++;
      s={generation,clients:[client],sourceOpen:true,pending:null,inner:null,last:null};
      actions.push({kind:'attach',generation,client},{kind:'source-open',generation});
    }
  }else if(event.kind==='disconnect'){
    if(s&&s.clients.includes(event.client)){
      actions.push({kind:'detach',generation:s.generation,client:event.client});
      s={...s,clients:s.clients.filter(c=>c!==event.client)};
      if(s.clients.length===0)finish('cancel');
    }
  }else if(s&&event.generation===s.generation){
    switch(event.kind){
      case 'source-next': {
        if(!s.sourceOpen)break;
        const due=event.at+state.dueTime;
        if(!Number.isSafeInteger(due))throw new RangeError('deadline exhausted');
        clearTimer();
        const token=allocate();
        s={...s!,pending:{token,query:event.query,due}};
        actions.push({kind:'timer-arm',generation:s.generation,token,query:event.query,due});
        break;
      }
      case 'source-complete': {
        if(!s.sourceOpen)break;
        const query=s.pending?.query;
        closeSource();clearTimer();
        if(query!==undefined)startInner(query);
        completeIfDone();
        break;
      }
      case 'source-error':
        if(s.sourceOpen)finish('error',event.error);
        break;
      case 'timer-due': {
        if(!s.pending||s.pending.token!==event.token||event.at<s.pending.due)break;
        const query=s.pending.query;clearTimer();startInner(query);break;
      }
      case 'inner-next': {
        if(!s.inner||s.inner.token!==event.token||s.last===event.value)break;
        s={...s,last:event.value};
        for(const client of s.clients)actions.push({kind:'next',generation:s.generation,client,token:event.token,value:event.value});
        break;
      }
      case 'inner-complete':
        if(s.inner?.token===event.token){closeInner();completeIfDone();}
        break;
      case 'inner-error':
        if(s.inner?.token===event.token)finish('error',event.error);
        break;
    }
  }
  return {state:{...state,time:event.at,generation,serial,session:s},actions};
};

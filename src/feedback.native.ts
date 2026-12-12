import {defer,scan,retry,repeat,type Observable} from 'rxjs';
import {initialThermal,stepThermal,initialFeedback,type Heating,type Disturbance,type Lag,type ThermalState,type FeedbackPolicy} from './feedback.js';

/** One simulated interval per source emission; no seed emission or hidden clock. */
export const thermalSimulation=(
  disturbances$:Observable<Disturbance>,temperature:number,previous:Heating='off',lag:Lag=0
):Observable<ThermalState>=>defer(()=>{
  if(lag!==0&&lag!==1)throw new RangeError('unsupported lag');
  return disturbances$.pipe(scan((state,w)=>stepThermal(state,w,lag),initialThermal(temperature,previous)));
});

/** Numeric subscription feedback; no implicit sharing or hidden retry delay. */
export const subscriptionFeedback=<T>(source$:Observable<T>,policy:FeedbackPolicy):Observable<T>=>{
  const p=initialFeedback(policy).policy;
  return p.kind==='retry'?source$.pipe(retry(p.count)):source$.pipe(repeat(p.count));
};

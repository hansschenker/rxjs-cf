import {
  asyncScheduler, debounceTime, distinctUntilChanged, share, switchMap,
  type Observable, type SchedulerLike
} from 'rxjs';

/** One description instance: lazy source observation; explicit sharing of all upstream state. */
export const sharedSearch = (
  source$:Observable<string>,
  project:(query:string)=>Observable<string>,
  dueTime:number,
  scheduler:SchedulerLike=asyncScheduler
):Observable<string>=>{
  if(!Number.isSafeInteger(dueTime)||dueTime<=0)throw new RangeError('positive safe integer dueTime required');
  return source$.pipe(
    debounceTime(dueTime,scheduler),
    switchMap(project),
    distinctUntilChanged(),
    share({resetOnError:true,resetOnComplete:true,resetOnRefCountZero:true})
  );
};

import { then, identity, cascade, type Machine } from './composition.js';
const good=then((n:number)=>String(n),(s:string)=>s.length);
const check:number=good(1);
const direct:number=identity(1);
void check;void direct;
// @ts-expect-error incompatible intermediate types
then((n:number)=>String(n),(b:boolean)=>Number(b));
const numbers:Machine<null,number,number>={initial:()=>null,step:(_,v)=>({state:null,outputs:[v]})};
const strings:Machine<null,string,string>={initial:()=>null,step:(_,v)=>({state:null,outputs:[v]})};
// @ts-expect-error incompatible alphabets
cascade(numbers,strings);

import {env} from 'cloudflare:test';
import {beforeEach,describe,expect,it,vi} from 'vitest';
import type {Env,Params} from '../src/types';
import {BotCoordinator} from '../src/bot';
import {run} from '../src/db';

const base=env as unknown as Env;
const mutations=['editMessageText','editMessageCaption','editMessageMedia','editMessageReplyMarkup','unpinChatMessage'];
async function privateTarget(key:string) {
 await run(base,"INSERT INTO messages(id,user_id,direction,source_chat,source_id,private_id,received_at,payload,tombstone,deletion_op) VALUES(1,'20001','in','20001',2,2,1,'{}',1,?)",`${base.RECOVERY_EPOCH}:${key}`);
 return {deletionRow:1};
}
let clock:number,apiStarts:number[];
function directBot(options:{afterChecks?:()=>void;beforePut?:(entries:Record<string,unknown>)=>void}={}) {
 const values=new Map<string,unknown>();
 const storage={
  get:async(key:string)=>values.get(key),
  put:async(key:string|Record<string,unknown>,value?:unknown)=>{
   const entries=typeof key==='string'?{[key]:value}:key;
   options.beforePut?.(entries);
   for(const [name,item]of Object.entries(entries))values.set(name,item);
  },
  delete:async(key:string)=>values.delete(key),
 };
 const client={...base,DB:new Proxy(base.DB,{get(target,key){
  if(key==='batch')return async(statements:D1PreparedStatement[])=>{const result=await target.batch(statements);options.afterChecks?.();return result;};
  const value=Reflect.get(target,key);return typeof value==='function'?value.bind(target):value;
 }})};
 const bot=new BotCoordinator({storage} as unknown as DurableObjectState,client);
 const invoke=(key:string,method:string,params:Params={chat_id:base.ADMIN_CHAT_ID,message_id:1},guard?:unknown)=>bot.fetch(new Request('https://bot/execute',{method:'POST',body:JSON.stringify({key:`${base.RECOVERY_EPOCH}:${key}`,method,params,guard})}));
 return {values,invoke};
}
beforeEach(()=>{
 clock=100000;apiStarts=[];vi.spyOn(Date,'now').mockImplementation(()=>clock);
 const schedule=setTimeout;
 vi.spyOn(globalThis,'setTimeout').mockImplementation(((handler:()=>void,delay=0)=>{clock+=delay;return schedule(handler,0);}) as typeof setTimeout);
 vi.mocked(fetch).mockImplementation(async()=>{apiStarts.push(clock);return Response.json({ok:true,result:true});});
});

describe('non-sending Telegram mutation pacing',()=>{
 it.each(mutations)('keeps %s separate from the group send allowance while retaining the global limit',async method=>{
  const {values,invoke}=directBot();
  expect((await invoke('mutation',method)).status).toBe(200);
  expect(values.get(`rate:mutation:${base.ADMIN_CHAT_ID}`)).toBe(103100);
  expect(values.has(`rate:${base.ADMIN_CHAT_ID}`)).toBe(false);
  clock=100039;
  expect((await invoke('global-blocked','sendMessage',{chat_id:20001,text:'Synthetic reply'})).status).toBe(200);
  expect(apiStarts[1]).toBe(100040);
  clock=100050;
  expect((await invoke('send-after-mutation','sendMessage')).status).toBe(200);
  expect(apiStarts).toEqual([100000,100040,100080]);
 });
 it('shares one conservative group mutation lane across edits and unpinning',async()=>{
  const {invoke}=directBot();
  for(const [index,method]of mutations.entries()) {
   if(index>0) {
    clock=100000+(index-1)*3100+50;
    const blocked=await invoke(`mutation-${index}`,method);
    expect(blocked.status).toBe(429);
    expect(await blocked.json()).toEqual({due:100000+index*3100});
   }
   clock=100000+index*3100;
   expect((await invoke(`mutation-${index}`,method)).status).toBe(200);
  }
  expect(apiStarts).toEqual(mutations.map((_,index)=>100000+index*3100));
 });
 it('allows a mutation while the shared group send lane is waiting and keeps private mutations paced',async()=>{
  const {values,invoke}=directBot();
  await invoke('send','sendMessage');clock+=50;
  expect((await invoke('edit','editMessageText')).status).toBe(200);
  expect(values.get(`rate:${base.ADMIN_CHAT_ID}`)).toBe(103100);
  clock+=50;
  expect((await invoke('private-edit','editMessageText',{chat_id:20001,message_id:2})).status).toBe(200);
  expect(values.get('rate:mutation:20001')).toBe(101150);
  clock+=50;
  const guard=await privateTarget('private-delete');
  const result=await invoke('private-delete','deleteMessage',{chat_id:20001,message_id:2},guard);
  expect(await result.json()).toMatchObject({status:'success',result:true});
  expect(apiStarts.at(-1)).toBe(101150);
  expect(values.get('rate:mutation:20001')).toBe(102200);
  expect(values.get('rate:20001')).toBeUndefined();
  expect(values.get(`rate:${base.ADMIN_CHAT_ID}`)).toBe(103100);
 });
 it.each(['unchanged','changed admin id','changed topic','duplicate admin id','missing admin id'])('rechecks the reply mapping before deletion (%s)',async scenario=>{
  const {invoke}=directBot();
  const key='reply-delete';
  const guard={...await privateTarget(key),deletionAdminId:scenario==='missing admin id'?undefined:501,threadVersion:{userId:'20001',threadId:40,version:1}};
  await run(base,"INSERT INTO users(tgid,first_contact,thread_id,binding_version) VALUES('20001',1,40,1)");
  await run(base,'UPDATE messages SET admin_id=?,thread_id=? WHERE id=1',scenario==='changed admin id'?502:501,scenario==='changed topic'?41:40);
  if(scenario==='duplicate admin id')await run(base,"INSERT INTO messages(user_id,direction,source_chat,source_id,admin_id,private_id,thread_id,received_at,payload) VALUES('20002','in','20002',3,501,3,42,1,'{}')");
  const response=await invoke(key,'deleteMessage',{chat_id:20001,message_id:2},guard);
  expect(await response.json()).toMatchObject(scenario==='unchanged'?{status:'success'}:{status:'failed',reason:'cancelled_by_state'});
  expect(apiStarts).toHaveLength(scenario==='unchanged'?1:0);
 });
 it.each(['unclaimed','group','other user','other id','other operation','ambiguous','already deleted','unknown','wrong source'])('refuses a %s delete at the last outbound boundary',async mismatch=>{
  const {values,invoke}=directBot();
  const guard=await privateTarget(mismatch==='other operation'?'different':'delete');
  if(mismatch==='ambiguous')await run(base,"INSERT INTO messages(user_id,direction,source_chat,source_id,private_id,received_at,payload) VALUES('20001','out',?,88,2,1,'{}')",base.ADMIN_CHAT_ID);
  if(mismatch==='already deleted'||mismatch==='unknown')await run(base,'UPDATE messages SET deletion=? WHERE id=1',mismatch==='unknown'?'unknown':'deleted');
  if(mismatch==='wrong source')await run(base,"UPDATE messages SET source_chat='20002' WHERE id=1");
  const target={chat_id:mismatch==='group'?base.ADMIN_CHAT_ID:mismatch==='other user'?20002:20001,message_id:mismatch==='other id'?3:2};
  const result=await invoke('delete','deleteMessage',target,mismatch==='unclaimed'?undefined:guard);
  expect(await result.json()).toMatchObject({status:'failed',reason:'cancelled_by_state'});
  expect(apiStarts).toEqual([]);
  expect([...values.keys()].some(key=>key.startsWith('rate:'))).toBe(false);
 });
 it.each(['pinChatMessage','createForumTopic'])('retains %s in the group send lane',async method=>{
  const {values,invoke}=directBot();await invoke('service',method);clock+=50;
  expect((await invoke('send','sendMessage')).status).toBe(429);
  expect(values.get(`rate:${base.ADMIN_CHAT_ID}`)).toBe(103100);
  expect(values.has(`rate:mutation:${base.ADMIN_CHAT_ID}`)).toBe(false);
 });
 it('shares a Telegram retry_after from a mutation across every lane and exempt methods',async()=>{
  const {values,invoke}=directBot();
  vi.mocked(fetch).mockImplementationOnce(async()=>{apiStarts.push(clock);clock+=2500;return Response.json({ok:false,error_code:429,parameters:{retry_after:2}});});
  const limited=await invoke('limited','editMessageText');
  expect(limited.status).toBe(429);expect(await limited.json()).toEqual({due:104500});
  expect(values.get('rate:backoff')).toBe(104500);
  expect(values.get(`rate:mutation:${base.ADMIN_CHAT_ID}`)).toBe(103100);
  clock=104499;
  for(const method of ['sendMessage','deleteMessage','setMessageReaction','getMe','answerCallbackQuery']) {
   const response=await invoke(`blocked-${method}`,method);
   expect(response.status).toBe(429);expect(await response.json()).toEqual({due:104500});
  }
  expect(apiStarts).toHaveLength(1);
  clock=104500;expect((await invoke('read','getMe',{})).status).toBe(200);
 });
 it('does not reserve either rate lane when the final binding guard cancels a mutation',async()=>{
  await run(base,"INSERT INTO users(tgid,first_contact,thread_id,binding_version) VALUES('20001',1,40,2)");
  const {values,invoke}=directBot();
  const response=await invoke('stale','editMessageText',undefined,{threadVersion:{userId:'20001',version:1,threadId:40}});
  expect(await response.json()).toMatchObject({status:'failed',reason:'cancelled_by_state'});
  expect([...values.keys()].some(key=>key.startsWith('rate:'))).toBe(false);
  expect(apiStarts).toEqual([]);
 });
});

describe('rate deadlines use the real API start after slow guards and storage',()=>{
 it.each([
  {method:'sendMessage',lane:`rate:${base.ADMIN_CHAT_ID}`,gap:3100},
  {method:'editMessageText',lane:`rate:mutation:${base.ADMIN_CHAT_ID}`,gap:3100},
  {method:'setMessageReaction',lane:`rate:reaction:${base.ADMIN_CHAT_ID}`,gap:1050},
 ])('preserves the $method interval after a slow final database check',async({method,lane,gap})=>{
  let first=true;
  const {values,invoke}=directBot({afterChecks:()=>{if(first){clock+=5000;first=false;}}});
  await invoke('first',method);
  expect(apiStarts).toEqual([105000]);expect(values.get(lane)).toBe(105000+gap);
  clock+=50;
  expect((await invoke('next',method)).status).toBe(gap-50<=1000?200:429);
  clock=105000+gap;expect((await invoke('next',method)).status).toBe(200);
  expect(apiStarts[1]-apiStarts[0]).toBe(gap);
 });
 it.each(['reservation','issued-journal'] as const)('preserves the interval after a slow %s write using bounded combined journal writes',async delayed=>{
  let first=true,writes=0;
  const {values,invoke}=directBot({beforePut:entries=>{
   writes++;
   const selected=delayed==='reservation'?Object.hasOwn(entries,'rate:global'):Object.values(entries).some(value=>(value as {phase?:string})?.phase==='issued');
   if(first&&selected){clock+=5000;first=false;}
  }});
  await invoke('first','sendMessage');
  expect(apiStarts).toEqual([105000]);
  expect(values.get(`rate:${base.ADMIN_CHAT_ID}`)).toBe(108100);
  expect(writes).toBe(2);
  clock+=50;expect((await invoke('next','sendMessage')).status).toBe(429);
  clock=108100;expect((await invoke('next','sendMessage')).status).toBe(200);
  expect(apiStarts[1]-apiStarts[0]).toBe(3100);
 });
});

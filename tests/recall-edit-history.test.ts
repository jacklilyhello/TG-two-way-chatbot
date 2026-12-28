import {env} from 'cloudflare:test';
import {beforeEach,describe,expect,it} from 'vitest';
import type {Env,Job,MessageRow,Params,TGMessage,TGUpdate} from '../src/types';
import type {IssueGuard,Outcome} from '../src/operations';
import {accept} from '../src/ingress';
import {execute} from '../src/coordinator';
import {all,one,run} from '../src/db';
import {handleReaction} from '../src/receipts';

interface Request {key:string;method:string;params:Params;guard?:IssueGuard}
let e:Env,requests:Request[],journal:Map<string,Outcome>;
let override:(r:Request)=>Outcome|undefined;
const incoming=(id:number,text:string|undefined,extra:Partial<TGMessage>={}):TGMessage=>({
  message_id:id,date:100,chat:{id:20001,type:'private'},from:{id:20001},text,...extra
});
const outgoing=(id:number,text:string|undefined,extra:Partial<TGMessage>={}):TGMessage=>({
  message_id:id,date:100,chat:{id:-1001234567890,type:'supergroup'},from:{id:10001},
  message_thread_id:40,is_topic_message:true,text,...extra
});
async function admit(id:number,message:TGMessage,edited=false) {
  const update:TGUpdate={update_id:id,[edited?'edited_message':'message']:message};
  await accept(e,update);
  return (await one<Job>(e,'SELECT * FROM jobs WHERE dedupe=?','u:'+id))!;
}
async function dispatch(id:number,message:TGMessage,edited=false) {
  const job=await admit(id,message,edited);
  await execute(e,job);
  return job;
}
const recall=(id:number,target:number)=>dispatch(id,outgoing(id,'/sc',{reply_to_message:outgoing(target,'target')}));
const row=async(id:number)=>(await one<MessageRow>(e,'SELECT * FROM messages WHERE source_id=?',id))!;
const calls=(method:string)=>requests.filter(r=>r.method===method);
const history=()=>all<{update_id:number;previous_text:string;archive_status:string}>(e,
  'SELECT update_id,previous_text,archive_status FROM message_revisions ORDER BY id');

beforeEach(async()=>{
  requests=[];journal=new Map();override=()=>undefined;
  let messageId=800;
  e={...env} as unknown as Env;
  e.JOBS={send:async()=>{}} as unknown as Queue;
  e.CONVERSATIONS={idFromName:(key:string)=>key,get:()=>({fetch:async()=>new Response('ok')})} as unknown as DurableObjectNamespace;
  e.BOT={idFromName:()=>e.INSTANCE_ID,get:()=>({fetch:async(url:string,init:RequestInit)=>{
    const request=JSON.parse(String(init.body)) as Request;
    if(url.endsWith('/journal'))return Response.json(journal.get(request.key)??{status:'unknown',reason:'missing journal'});
    if(!journal.has(request.key)) {
      requests.push(request);
      const result=request.method==='sendMediaGroup'?(request.params.media as Params[]).map(()=>({message_id:++messageId})):
        ['copyMessage','sendMessage'].includes(request.method)?{message_id:++messageId}:true;
      journal.set(request.key,override(request)??{status:'success',result});
    }
    return Response.json(journal.get(request.key));
  }})} as unknown as DurableObjectNamespace;
  await run(e,"INSERT INTO users(tgid,first_contact,thread_id,binding_version,card_id) VALUES('20001',1,40,1,500),('20002',1,41,1,600)");
});

describe('edits keep the private original and the administrator copy linked',()=>{
  it('orders quick edits and UTF-16 entities, suppresses duplicate and stale updates, and never copies history into replies',async()=>{
    const original='100 <&> 😃',second='200 👨‍👩‍👧',latest='300 🌐 link';
    await dispatch(1,incoming(11,original));
    expect(requests[0]).toMatchObject({method:'sendMessage',params:{text:original,chat_id:e.ADMIN_CHAT_ID,message_thread_id:40}});
    const edit=await dispatch(2,incoming(11,second,{edit_date:101}),true);
    await execute(e,edit);
    await dispatch(3,incoming(11,second,{edit_date:101}),true);
    const entity={type:'text_link',offset:latest.indexOf('link'),length:4,url:'https://example.com/'};
    await dispatch(5,incoming(11,latest,{edit_date:101,entities:[entity]}),true);
    await dispatch(4,incoming(11,'stale',{edit_date:101}),true);
    const old=original+'\n\n'+second,prefix=old+'\n\n编辑为：';
    const edits=calls('editMessageText');
    expect(edits).toHaveLength(2);
    expect(edits[1].params).toEqual({chat_id:e.ADMIN_CHAT_ID,message_id:801,text:prefix+latest,
      entities:[{type:'strikethrough',offset:0,length:old.length},{...entity,offset:prefix.length+entity.offset}],
      link_preview_options:{is_disabled:true}});
    expect(await history()).toEqual([{update_id:2,previous_text:original,archive_status:'inline'},{update_id:5,previous_text:second,archive_status:'inline'}]);
    const reply=outgoing(20,'response',{reply_to_message:outgoing(801,prefix+latest)});
    Object.assign(reply,{quote:{text:original,position:0}});
    await dispatch(6,reply);
    expect(calls('copyMessage')[0].params).toEqual({chat_id:'20001',from_chat_id:e.ADMIN_CHAT_ID,message_id:20,
      reply_parameters:{message_id:11,allow_sending_without_reply:true}});
    await dispatch(7,{...reply,text:'revised',edit_date:110},true);
    expect(calls('editMessageText').at(-1)?.params).toEqual({chat_id:'20001',message_id:802,text:'revised'});
    expect(await history()).toHaveLength(2);
    await recall(8,801);
    await dispatch(9,incoming(11,'do not restore',{edit_date:111}),true);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual([{chat_id:'20001',message_id:11}]);
    expect(calls('editMessageText')).toHaveLength(3);
    expect(await row(11)).toMatchObject({admin_id:801,private_id:11,tombstone:1,deletion:'deleted'});
    expect(await history()).toHaveLength(2);
  });

  it.each(['photo','video','document','audio','voice'] as const)('keeps %s and edits only its caption, including caption removal',async kind=>{
    const file={file_id:'fixture',file_unique_id:'same-file'};
    const media={[kind]:kind==='photo'?[file]:file};
    await dispatch(1,incoming(11,undefined,{...media,caption:'first'}));
    expect(calls('copyMessage')[0].params).toMatchObject({chat_id:e.ADMIN_CHAT_ID,message_id:11,caption:'first'});
    await dispatch(2,incoming(11,undefined,{...media,caption:'🧩 新',edit_date:101,caption_entities:[{type:'bold',offset:3,length:1}]}),true);
    await dispatch(3,incoming(11,undefined,{...media,edit_date:102}),true);
    const edits=calls('editMessageCaption');
    expect(edits.map(r=>r.params.caption)).toEqual(['first\n\n编辑为：🧩 新','first\n\n🧩 新\n\n编辑为：（说明已移除）']);
    expect(edits[0].params).toMatchObject({message_id:801,chat_id:e.ADMIN_CHAT_ID,
      caption_entities:[{type:'strikethrough',offset:0,length:5},{type:'bold',offset:'first\n\n编辑为：🧩 '.length,length:1}]});
    expect(calls('editMessageMedia')).toHaveLength(0);
    await recall(4,801);
    expect(calls('deleteMessage').map(r=>r.params.message_id)).toEqual([11]);
    expect(await history()).toHaveLength(2);
  });

  it('keeps format-only edits once and preserves the old strike if Telegram rejects a source entity',async()=>{
    await dispatch(1,incoming(11,'hello'));
    const bold={type:'bold',offset:0,length:5};
    override=r=>r.method==='editMessageText'&&!r.key.endsWith(':format')?{status:'failed',code:400,reason:"can't parse entities"}:undefined;
    const edited=incoming(11,'hello',{entities:[bold],edit_date:102});
    const job=await dispatch(2,edited,true);
    await execute(e,job);
    await dispatch(3,{...edited,entities:[{length:5,offset:0,type:'bold'}]},true);
    expect(calls('editMessageText')).toHaveLength(2);
    expect(calls('editMessageText')[1].params.entities).toEqual([{type:'strikethrough',offset:0,length:5}]);
    expect(await history()).toHaveLength(1);
    expect((await row(11)).version).toBe(3);
  });

  it.each(['text','photo','video'] as const)('groups consecutive format-only %s versions with one struck copy and accurate current offsets',async kind=>{
    const value='🍀 <&> same',bold={type:'bold',offset:0,length:value.length};
    const message=(text:string,entities:Params[]=[])=>kind==='text'?incoming(11,text,{entities}):
      incoming(11,undefined,{[kind]:kind==='photo'?[{file_id:'pic'}]:{file_id:'clip'},caption:text,caption_entities:entities});
    await dispatch(1,message(value));
    await dispatch(2,{...message(value,[bold]),edit_date:102},true);
    const latest='✨ next',italic={type:'italic',offset:2,length:4};
    const job=await dispatch(3,{...message(latest,[italic]),edit_date:103},true);
    await execute(e,job);
    const old=value+'\n（格式变化 · 纯文本 → 粗体）',prefix=old+'\n\n编辑为：';
    const edits=calls(kind==='text'?'editMessageText':'editMessageCaption');
    expect(edits).toHaveLength(2);
    const params=edits[1].params;
    expect(params.text??params.caption).toBe(prefix+latest);
    expect(params.entities??params.caption_entities).toEqual([
      {type:'strikethrough',offset:0,length:old.length},{...italic,offset:prefix.length+italic.offset}]);
    expect((await history()).map(h=>h.update_id)).toEqual([2,3]);
    await recall(4,801);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual([{chat_id:'20001',message_id:11}]);
  });

  it('distinguishes visual changes from reordered or duplicated entity metadata and never republishes a hidden target',async()=>{
    const bold={type:'bold',offset:0,length:5},italic={...bold,type:'italic'};
    const first={...bold,type:'text_link',url:'https://example.com/first'};
    const second={...first,url:'https://example.com/second'};
    const edit=(id:number,entities:Params[],text='label')=>dispatch(id,incoming(11,text,{entities,edit_date:100+id}),true);
    await dispatch(1,incoming(11,'label',{entities:[bold,italic]}));
    await edit(2,[italic,bold,bold]);
    expect(calls('editMessageText')).toHaveLength(0);
    await edit(3,[first]);await edit(4,[second]);await edit(5,[],'end');
    expect((await history()).map(h=>h.update_id)).toEqual([3,4,5]);
    const display=calls('editMessageText').at(-1)!.params;
    expect(String(display.text).match(/label/g)).toHaveLength(1);
    expect(display.text).toContain('文字链接 → 文字链接');
    expect(JSON.stringify(display)).not.toContain('example.com');
    expect(display.entities).toHaveLength(1);
  });

  it('keeps a repeated phrase after a different intervening message in chronological order',async()=>{
    await dispatch(1,incoming(11,'one'));
    for(const [id,text] of [[2,'two'],[3,'one'],[4,'end']] as const)
      await dispatch(id,incoming(11,text,{edit_date:100+id}),true);
    expect(calls('editMessageText').at(-1)!.params.text).toBe('one\n\ntwo\n\none\n\n编辑为：end');
  });

  it('preserves format history once on a protected overflow page and leaves the entire latest text in place',async()=>{
    await dispatch(1,incoming(11,'stable'));
    await dispatch(2,incoming(11,'stable',{entities:[{type:'bold',offset:0,length:6}],edit_date:102}),true);
    const latest='🧩'.repeat(4096);
    const job=await dispatch(3,incoming(11,latest,{edit_date:103}),true);
    await execute(e,job);
    const text='stable\n（格式变化 · 纯文本 → 粗体）';
    expect(calls('editMessageText').at(-1)!.params.text).toBe(latest);
    const archive=requests.filter(r=>r.key.endsWith(':history'));
    expect(archive).toHaveLength(1);
    expect(archive[0].params).toMatchObject({text,protect_content:true,chat_id:e.ADMIN_CHAT_ID,
      entities:[{type:'strikethrough',offset:0,length:text.length}],reply_parameters:{message_id:801}});
    expect((await history()).map(h=>h.archive_status)).toEqual(['success','success']);
  });

  it('shortens only the format annotation if a previous page would exceed 4096 characters',async()=>{
    const long='z'.repeat(4080);
    await dispatch(1,incoming(11,long));
    await dispatch(2,incoming(11,'a',{edit_date:102}),true);
    await dispatch(3,incoming(11,'a',{entities:[{type:'bold',offset:0,length:1}],edit_date:103}),true);
    await dispatch(4,incoming(11,'new'.repeat(50),{edit_date:104}),true);
    const archive=requests.filter(r=>r.key.endsWith(':history'));
    expect(archive).toHaveLength(1);
    expect(archive[0].params.text).toBe(long+'\n\na 2版');
    expect(String(archive[0].params.text).length).toBeLessThanOrEqual(4096);
    expect(await history()).toHaveLength(3);
  });

  it.each([1024,4096])('archives an overflowing page once to a protected forum reply while retaining all %i current characters',async limit=>{
    const value='🙂'.repeat(limit);
    const msg=(text:string)=>limit===4096?incoming(11,text):incoming(11,undefined,{photo:[{file_id:'photo'}],caption:text});
    await dispatch(1,msg('previous'));
    const job=await dispatch(2,{...msg(value),edit_date:102},true);
    await execute(e,job);
    const edited=calls(limit===4096?'editMessageText':'editMessageCaption')[0].params;
    expect(edited.text??edited.caption).toBe(value);
    const archives=requests.filter(r=>r.key.endsWith(':history'));
    expect(archives).toHaveLength(1);
    expect(archives[0].params).toMatchObject({chat_id:e.ADMIN_CHAT_ID,message_thread_id:40,reply_parameters:{message_id:801},
      text:'previous',protect_content:true,entities:[{type:'strikethrough',offset:0,length:8}]});
    expect(await history()).toEqual([{previous_text:'previous',update_id:2,archive_status:'success'}]);
    expect(requests.every(r=>r.params.chat_id===e.ADMIN_CHAT_ID)).toBe(true);
  });

  it('keeps oversized client captions in protected replies, retires each reply in place and recalls the actual media',async()=>{
    const photo=(caption:string)=>incoming(11,undefined,{photo:[{file_id:'photo'}],caption});
    const first='甲'.repeat(1200),second='🧩'.repeat(1350);
    const original=await dispatch(1,photo(first));
    await execute(e,original);
    expect((await row(11)).long_caption_id).toBe(802);
    expect(calls('copyMessage')[0].params.caption).toContain('1024');
    const job=await dispatch(2,{...photo(second),edit_date:102},true);
    await execute(e,job);
    await dispatch(3,{...photo(second),edit_date:103},true);
    expect((await row(11)).long_caption_id).toBe(803);
    await dispatch(4,{...photo('short'),edit_date:104},true);
    expect(calls('sendMessage').map(r=>r.params.text)).toEqual([first,second]);
    expect(calls('sendMessage').every(r=>r.params.protect_content&&r.params.chat_id===e.ADMIN_CHAT_ID)).toBe(true);
    expect(calls('editMessageText').map(r=>[r.params.message_id,r.params.entities])).toEqual([
      [802,[{type:'strikethrough',offset:0,length:first.length}]],
      [803,[{type:'strikethrough',offset:0,length:second.length}]]
    ]);
    expect(calls('editMessageCaption').at(-1)?.params).toMatchObject({message_id:801,caption:'编辑为：short'});
    expect((await row(11)).long_caption_id).toBeNull();
    expect(await history()).toHaveLength(2);
    await recall(5,803);
    expect(calls('deleteMessage')).toHaveLength(0);
    await recall(6,801);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual([{chat_id:'20001',message_id:11}]);
  });

  it('does not repeat an unknown archival reply or reissue an uncertain edit after a second execution',async()=>{
    await dispatch(1,incoming(11,'a'.repeat(4096)));
    override=r=>r.method==='editMessageText'||r.key.endsWith(':history')?{status:'unknown',reason:'interruption'}:undefined;
    const job=await dispatch(2,incoming(11,'latest',{edit_date:102}),true);
    await execute(e,job);
    expect(calls('editMessageText')).toHaveLength(1);
    expect(requests.filter(r=>r.key.endsWith(':history'))).toHaveLength(1);
    expect((await history())[0]).toMatchObject({archive_status:'unknown'});
    expect(requests.every(r=>r.params.chat_id===e.ADMIN_CHAT_ID)).toBe(true);
  });

  it('commits a revision once after a crash between Telegram success and the D1 batch',async()=>{
    await dispatch(1,incoming(11,'before'));
    const job=await admit(2,incoming(11,'after',{edit_date:102}),true);
    const faulty={...e,DB:new Proxy(e.DB,{get(db,key){
      if(key==='prepare')return (sql:string)=>{
        if(sql.startsWith('INSERT OR IGNORE INTO message_revisions'))throw new Error('revision interruption');
        return db.prepare(sql);
      };
      const value=Reflect.get(db,key);return typeof value==='function'?value.bind(db):value;
    }})};
    await expect(execute(faulty,job)).rejects.toThrow('revision interruption');
    expect(await history()).toEqual([]);
    await execute(e,job);await execute(e,job);
    expect(calls('editMessageText')).toHaveLength(1);
    expect(await history()).toEqual([{update_id:2,previous_text:'before',archive_status:'inline'}]);
    expect((await row(11)).version).toBe(2);
  });
});

describe('private-only recall and actionable administrator feedback',()=>{
  it.each(['text','photo','caption','video','document'] as const)('recalls only the private copy of an administrator %s and confirms the original with a marker',async kind=>{
    const file={file_id:'synthetic-file'};
    const media=kind==='text'?{}:kind==='video'?{video:file}:kind==='document'?{document:file}:
      {photo:[file],...(kind==='caption'?{caption:'original'}:{})};
    const original=outgoing(20,kind==='text'?'original':undefined,media);
    await dispatch(1,original);
    if(kind==='caption'||kind==='text'){
      await dispatch(2,{...original,[kind]:'updated',edit_date:102},true);
      const edit=calls(kind==='caption'?'editMessageCaption':'editMessageText')[0];
      expect(edit.params).toMatchObject({message_id:801,chat_id:'20001',[kind]:'updated'});
      expect(JSON.stringify(edit.params)).not.toContain('original');
    }
    const job=await recall(3,20);
    await execute(e,job);
    const reaction=(await one<Job>(e,"SELECT * FROM jobs WHERE kind='reaction' AND state='pending'"))!;
    await handleReaction(e,reaction);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual([{chat_id:'20001',message_id:801}]);
    expect(calls('setMessageReaction').map(r=>r.params)).toEqual([{chat_id:e.ADMIN_CHAT_ID,message_id:20,reaction:[{type:'emoji',emoji:'👎'}]}]);
    expect(calls('sendMessage')).toHaveLength(0);
    await recall(4,20);
    expect(calls('deleteMessage')).toHaveLength(1);
    expect(calls('sendMessage').map(r=>r.params)).toEqual([{chat_id:e.ADMIN_CHAT_ID,message_thread_id:40,text:expect.stringContaining('此前已确认删除')}]);
    await dispatch(5,{...original,text:'do not resend',edit_date:103},true);
    await execute(e,(await one<Job>(e,"SELECT * FROM jobs WHERE dedupe='u:1'"))!);
    expect(calls('copyMessage')).toHaveLength(1);
    expect(await history()).toEqual([]);
  });

  it.each([
    ['expired',400,"Bad Request: message can't be deleted",'48 小时'],
    ['denied',403,'Forbidden','无权'],
    ['missing',400,'Bad Request: message to delete not found','找不到目标消息'],
    ['restricted',400,"Bad Request: message can't be deleted",'未提供更具体的原因'],
    ['failed',400,'opaque platform refusal','明确拒绝'],
    ['unknown',0,'network interruption','结果未知'],
    ['unknown',-1,'invalid success result','结果未知']
  ] as const)('reports %s to the administrator without leaking Telegram details or marking success',async(status,code,reason,expected)=>{
    await dispatch(1,incoming(11,'original',{date:status==='expired'?1:Math.floor(Date.now()/1000)}));
    override=r=>r.method!=='deleteMessage'?undefined:code===0?{status:'unknown',reason}:code===-1?{status:'success',result:false}:{status:'failed',code,reason};
    const job=await recall(2,801);
    await execute(e,job);
    expect(await row(11)).toMatchObject({tombstone:1,deletion:status});
    expect(calls('deleteMessage')).toHaveLength(1);
    const notice=calls('sendMessage').at(-1)!.params;
    expect(notice).toMatchObject({chat_id:e.ADMIN_CHAT_ID,message_thread_id:40,text:expect.stringContaining(expected)});
    expect(notice.text).not.toContain(reason);
    expect(await one(e,'SELECT * FROM receipts')).toBeNull();
    if(status==='unknown'){
      await recall(3,801);
      expect(calls('deleteMessage')).toHaveLength(1);
      expect(calls('sendMessage').at(-1)!.params.text).toContain('结果未知');
    }
  });

  it('uses private delivery time for a delayed administrator copy and clears the stale success marker',async()=>{
    await dispatch(1,outgoing(20,'delayed'));
    override=r=>r.method==='deleteMessage'?{status:'failed',code:400,reason:"message can't be deleted"}:undefined;
    await recall(2,20);
    expect((await row(20)).deletion).toBe('restricted');
    expect(await one(e,'SELECT emoji FROM receipts WHERE admin_id=20')).toEqual({emoji:null});
    await run(e,"UPDATE operations SET updated_at=1 WHERE method='copyMessage'");
    await recall(3,20);
    expect((await row(20)).deletion).toBe('expired');
  });

  it('explains missing, root, malformed, cross-topic, ambiguous and duplicate references without guessing a target',async()=>{
    await dispatch(1,incoming(11,'first'));
    await dispatch(2,outgoing(2,'/sc'));
    await recall(3,40);
    await recall(4,500);
    await dispatch(5,outgoing(5,'/sc argument',{reply_to_message:outgoing(801,'first')}));
    await dispatch(6,outgoing(6,'/sc',{reply_to_message:outgoing(801,'first',{message_thread_id:41})}));
    await run(e,"INSERT INTO messages(user_id,direction,source_chat,source_id,admin_id,private_id,thread_id,received_at,delivery,payload) VALUES('20002','in','20002',12,801,12,41,1,'success','{}')");
    await recall(7,801);
    await run(e,"UPDATE messages SET admin_id=802,user_id='20001',private_id=11,thread_id=40 WHERE user_id='20002'");
    await recall(8,801);
    const notices=calls('sendMessage').slice(1);
    expect(notices).toHaveLength(7);
    expect(notices.every(r=>r.params.chat_id===e.ADMIN_CHAT_ID&&r.params.message_thread_id===40&&String(r.params.text).startsWith('未删除'))).toBe(true);
    expect(calls('deleteMessage')).toEqual([]);
  });

  it.each(['success','unknown'] as const)('reads a previous issued %s deletion from the coordinator journal after D1 interruption',async phase=>{
    await dispatch(1,incoming(11,'first'));
    const op=e.RECOVERY_EPOCH+':delete:1:previous';
    await run(e,"UPDATE messages SET deletion_op=?,tombstone=1 WHERE source_id=11",op);
    await run(e,"INSERT INTO operations(op_key,method,phase,created_at,updated_at) VALUES(?,'deleteMessage','issued',1,1)",op);
    if(phase==='success')journal.set(op,{status:'success',result:true});
    await recall(2,801);
    expect(calls('deleteMessage')).toEqual([]);
    expect((await row(11)).deletion).toBe(phase==='success'?'deleted':'unknown');
    expect(await one(e,'SELECT phase FROM operations WHERE op_key=?',op)).toEqual({phase});
  });

  it.each([false,true])('checks the private album member against its frozen batch response (swapped=%s)',async swapped=>{
    const first=await admit(1,outgoing(20,undefined,{media_group_id:'group',photo:[{file_id:'one'}]}));
    await admit(2,outgoing(21,undefined,{media_group_id:'group',photo:[{file_id:'two'}]}));
    await run(e,'UPDATE media_groups SET due_at=0');
    await execute(e,first);
    if(swapped)await run(e,'UPDATE messages SET private_id=1603-private_id');
    await recall(3,21);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual(swapped?[]:[{chat_id:'20001',message_id:802}]);
    expect((await row(20)).deletion).toBe('none');
    expect((await row(21)).deletion).toBe(swapped?'conflict':'deleted');
    expect(calls('sendMessage').every(r=>r.params.chat_id===e.ADMIN_CHAT_ID)).toBe(true);
  });

  it.each([false,true])('checks the inbound admin album copy before claiming a private original (swapped=%s)',async swapped=>{
    const first=await admit(1,incoming(11,undefined,{media_group_id:'photos',photo:[{file_id:'left'}]}));
    await admit(2,incoming(12,undefined,{media_group_id:'photos',photo:[{file_id:'right'}]}));
    await run(e,'UPDATE media_groups SET due_at=0');
    await execute(e,first);
    expect([(await row(11)).admin_id,(await row(12)).admin_id]).toEqual([801,802]);
    if(swapped)await run(e,'UPDATE messages SET admin_id=1603-admin_id');
    await recall(3,802);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual(swapped?[]:[{chat_id:'20001',message_id:12}]);
    expect(await row(11)).toMatchObject({tombstone:0,deletion:'none'});
    if(swapped) {
      expect(await row(12)).toMatchObject({tombstone:0,deletion:'none'});
      expect(calls('sendMessage').at(-1)?.params.text).toContain('副本映射冲突');
    } else expect(calls('deleteMessage')[0].guard).toMatchObject({deletionAdminId:802,threadVersion:{threadId:40}});
  });

  it.each(['chat','thread'])('rejects an inbound send result from another %s before claiming the original',async mismatch=>{
    override=r=>r.method==='sendMessage'?{status:'success',result:{message_id:801,
      chat:{id:mismatch==='chat'?-1001112223334:Number(e.ADMIN_CHAT_ID)},message_thread_id:mismatch==='thread'?41:40}}:undefined;
    await dispatch(1,incoming(11,'first'));
    await recall(2,801);
    expect(calls('deleteMessage')).toHaveLength(0);
    expect(await row(11)).toMatchObject({tombstone:0,deletion:'none'});
    expect(calls('sendMessage').at(-1)?.params.text).toContain('副本映射冲突');
  });

  it('rejects duplicate Telegram album IDs without guessing a mapping or deleting any member',async()=>{
    const first=await admit(1,outgoing(20,undefined,{media_group_id:'group',photo:[{file_id:'one'}]}));
    await admit(2,outgoing(21,undefined,{media_group_id:'group',photo:[{file_id:'two'}]}));
    await run(e,'UPDATE media_groups SET due_at=0');
    override=r=>r.method==='sendMediaGroup'?{status:'success',result:[{message_id:900},{message_id:900}]}:undefined;
    await execute(e,first);
    expect(await all(e,'SELECT delivery,private_id FROM messages')).toEqual([{delivery:'unknown',private_id:null},{delivery:'unknown',private_id:null}]);
    await recall(3,21);
    expect(calls('deleteMessage')).toHaveLength(0);
    expect(calls('sendMessage').at(-1)?.params.text).toContain('未知');
  });

  it('does not issue a delete for a private /sc, an unauthorized administrator or a forwarded or edited command',async()=>{
    await dispatch(1,incoming(11,'first'));
    await dispatch(2,incoming(12,'/sc',{reply_to_message:incoming(11,'first')}));
    await dispatch(3,outgoing(21,'/sc',{from:{id:20001},reply_to_message:outgoing(801,'first')}));
    await dispatch(4,outgoing(22,'/sc',{reply_to_message:outgoing(801,'first'),forward_origin:{type:'user',sender_user:{id:20002},date:100}}));
    await dispatch(5,outgoing(23,'/sc',{reply_to_message:outgoing(801,'first'),edit_date:102}),true);
    expect(calls('deleteMessage')).toHaveLength(0);
    expect(calls('sendMessage').every(r=>r.params.chat_id===e.ADMIN_CHAT_ID)).toBe(true);
    expect(await row(11)).toMatchObject({tombstone:0,deletion:'none'});
  });
});

describe('album replies collapsed onto the first member',()=>{
  async function open(inbound=false) {
    const message=inbound?incoming:outgoing;
    const first=await admit(1,message(20,undefined,{media_group_id:'pair',photo:[{file_id:'blue'}]}));
    await admit(2,message(21,undefined,{media_group_id:'pair',photo:[{file_id:'green'}]}));
    await run(e,'UPDATE media_groups SET due_at=0');
    await execute(e,first);
    const command=await recall(3,inbound?801:20);
    await execute(e,command);
    const menus=calls('sendMessage').filter(r=>r.key.endsWith(':selection'));
    expect(menus).toHaveLength(1);
    expect(menus[0].params).toMatchObject({chat_id:e.ADMIN_CHAT_ID,message_thread_id:40,
      reply_parameters:{message_id:inbound?801:20},text:expect.stringContaining('尚未删除')});
    const {inline_keyboard:keyboard}=menus[0].params.reply_markup as {inline_keyboard:{text:string;callback_data:string}[][]};
    expect(keyboard.flat().map(b=>b.text)).toEqual(['撤回第 1 项','撤回第 2 项','取消']);
    expect(calls('deleteMessage')).toHaveLength(0);
    expect((await row(20)).tombstone).toBe(0);
    const tokens=keyboard.flat().map(b=>b.callback_data);
    expect(new Set(tokens).size).toBe(3);
    return {tokens,command};
  }
  async function press(id:number,data:string,extra:Partial<TGMessage>={},actor=10001) {
    const update:TGUpdate={update_id:id,callback_query:{id:'cb'+id,from:{id:actor},data,
      message:outgoing(803,'menu',{from:{id:Number(e.EXPECTED_BOT_ID),is_bot:true},...extra})}};
    await accept(e,update);
    const job=(await one<Job>(e,'SELECT * FROM jobs WHERE dedupe=?','u:'+id))!;
    await execute(e,job);
    return job;
  }
  it.each([false,true])('recalls exactly the chosen second member and consumes all sibling buttons (inbound=%s)',async inbound=>{
    const {tokens,command}=await open(inbound);
    const choice=await press(4,tokens[1]);
    await execute(e,choice);
    await execute(e,command);
    await press(5,tokens[0]);
    await press(6,tokens[1]);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual([{chat_id:'20001',message_id:inbound?21:802}]);
    expect(calls('deleteMessage')[0].guard?.deletionAdminId).toBe(inbound?802:21);
    expect(await row(20)).toMatchObject({deletion:'none',tombstone:0});
    expect(await row(21)).toMatchObject({deletion:'deleted',tombstone:1});
    expect(calls('sendMessage').filter(r=>r.key.endsWith(':selection'))).toHaveLength(1);
    expect(calls('sendMessage').some(r=>String(r.params.text).includes('已确认1/2'))).toBe(true);
    expect(calls('editMessageText')).toHaveLength(1);
    expect(calls('editMessageText')[0].params).toMatchObject({chat_id:e.ADMIN_CHAT_ID,message_id:803,reply_markup:{inline_keyboard:[]}});
    expect(calls('sendMessage').every(r=>r.params.chat_id===e.ADMIN_CHAT_ID)).toBe(true);
    expect(await one(e,"SELECT COUNT(*) n FROM callback_actions WHERE kind='album_recall' AND used=0")).toEqual({n:0});
  });
  it('allows selecting the first member explicitly',async()=>{
    const {tokens}=await open();
    await press(4,tokens[0]);
    expect(calls('deleteMessage').map(r=>r.params)).toEqual([{chat_id:'20001',message_id:801}]);
    expect(await row(21)).toMatchObject({deletion:'none',tombstone:0});
  });
  it('cancels without authorizing later clicks',async()=>{
    const {tokens}=await open();
    await press(4,tokens[2]);
    await press(5,tokens[1]);
    expect(calls('deleteMessage')).toHaveLength(0);
    expect(calls('editMessageText')[0].params.text).toContain('已取消');
  });
  it.each(['thread','binding','wrong bot','wrong actor','message','instance','epoch','expired','version','swapped','late member'] as const)(
    'refuses a stale or invalid %s choice without changing a private original',async mismatch=>{
    const {tokens}=await open();
    if(mismatch==='binding')await run(e,"UPDATE users SET binding_version=3 WHERE tgid='20001'");
    if(mismatch==='instance'||mismatch==='epoch')await run(e,`UPDATE callback_actions SET payload=json_set(payload,'$.${mismatch}','other') WHERE kind='album_recall'`);
    if(mismatch==='expired')await run(e,"UPDATE callback_actions SET expires_at=1 WHERE kind='album_recall'");
    if(mismatch==='version')await run(e,"UPDATE messages SET version=version+1 WHERE source_id=21");
    if(mismatch==='swapped')await run(e,'UPDATE messages SET private_id=1603-private_id');
    if(mismatch==='late member')await admit(7,outgoing(22,undefined,{media_group_id:'pair',photo:[{file_id:'new'}]}));
    if(mismatch==='wrong actor')e.ADMIN_IDS+=',10002';
    await press(4,tokens[1],mismatch==='thread'?{message_thread_id:41}:mismatch==='wrong bot'?{from:{id:9,is_bot:true}}:
      mismatch==='message'?{message_id:900}:{},mismatch==='wrong actor'?10002:10001);
    expect(calls('deleteMessage')).toHaveLength(0);
    for(const id of [20,21])expect(await row(id)).toMatchObject({tombstone:0,deletion:'none'});
  });
  it('recovers an already accepted selection after a retry past expiry without reissuing deletion',async()=>{
    const {tokens}=await open(true);
    const job=await press(4,tokens[1]);
    await run(e,"UPDATE callback_actions SET expires_at=1 WHERE kind='album_recall'");
    await execute(e,job);
    expect(calls('deleteMessage')).toHaveLength(1);
    expect(calls('sendMessage').filter(r=>r.key.includes('album-summary'))).toHaveLength(1);
  });
});

import type {Env,Job,MessageRow,TGUpdate,UserRow} from './types';
import {all,now,one,run,stmt} from './db';
import {call} from './operations';
import {deletionNotice,validPrivateRow} from './deletion';

interface Action {
  token:string;kind:string;user_id:string;actor_id:string;thread_id:number|null;
  version:number;payload:string;expires_at:number;used:number;
}
interface Selection {
  instance:string;epoch:string;menu:string;anchor:number;snapshot:string;position:number;messageId?:number;
}
type Entry=Pick<MessageRow,'id'|'admin_id'|'private_id'|'user_id'|'direction'|'source_chat'|'source_id'|'thread_id'|'business'|'version'|'epoch'|'delivery'|'media_group'>;
const ordered=(e:Env,row:MessageRow)=>all<Entry>(e,`SELECT id,admin_id,private_id,user_id,direction,source_chat,source_id,
  thread_id,business,version,epoch,delivery,media_group FROM messages WHERE source_chat=? AND media_group=?
  ORDER BY admin_id,id LIMIT 11`,row.source_chat,row.media_group);
const snapshot=(rows:Entry[])=>JSON.stringify(rows.map(r=>[r.id,r.admin_id,r.private_id,r.user_id,r.direction,r.source_chat,
  r.source_id,r.thread_id,r.business,r.version,r.epoch,r.delivery,r.media_group]));
const positive=(id:number|null)=>id!==null&&Number.isSafeInteger(id)&&id>0;

/** Some Telegram clients reply to the first message even when the user clicks a
 * different picture. Do not use that ambiguous reply as deletion consent. */
export async function offerAlbumChoice(e:Env,job:Job,u:UserRow,row:MessageRow,actor:string):Promise<boolean> {
  if(!row.media_group)return false;
  const rows=await ordered(e,row);
  const menu=`${e.RECOVERY_EPOCH}:album-recall:${job.id}`;
  const failed=(text:string)=>deletionNotice(e,`sc:${job.id}:selection-error`,u.thread_id,text);
  if(rows.some(r=>r.delivery==='unknown')) {
    await failed('未删除：相册投递结果未知，无法安全确认成员。');
    return true;
  }
  if(rows.length<2||rows.length>10||!rows.some(r=>r.id===row.id)||
    rows.some(r=>r.user_id!==u.tgid||r.direction!==row.direction||r.thread_id!==u.thread_id||r.business!==1||
      !positive(r.admin_id)||!positive(r.private_id)||r.delivery!=='success')||
    new Set(rows.map(r=>r.admin_id)).size!==rows.length||new Set(rows.map(r=>r.private_id)).size!==rows.length) {
    await failed('未删除：相册成员未收齐或映射不一致，无法安全确认序号。请核对后重试。');
    return true;
  }
  if(rows[0].id!==row.id)return false;

  const frozen=snapshot(rows),expires=now()+15*60_000;
  const positions=Array.from({length:rows.length+1},(_,i)=>i);
  // Keep the original tokens on a replay, including after a successful send
  // but before the menu's Telegram message ID was saved.
  const where="kind='album_recall' AND user_id=? AND actor_id=? AND thread_id=? AND version=? AND json_extract(payload,'$.menu')=?";
  const scope=[u.tgid,actor,u.thread_id,u.binding_version,menu];
  const tokens=positions.map(()=>crypto.randomUUID().replace(/-/g,''));
  const payload=JSON.stringify({instance:e.INSTANCE_ID,epoch:e.RECOVERY_EPOCH,menu,anchor:row.id,snapshot:frozen});
  const results=await e.DB.batch<Action>([
    stmt(e,`INSERT INTO callback_actions(token,kind,user_id,actor_id,thread_id,version,payload,expires_at)
      SELECT value,'album_recall',?,?,?,?,json_set(?,'$.position',key),? FROM json_each(?)
      WHERE NOT EXISTS(SELECT 1 FROM callback_actions WHERE ${where})`,
      u.tgid,actor,u.thread_id,u.binding_version,payload,expires,JSON.stringify(tokens),...scope),
    stmt(e,`SELECT * FROM callback_actions WHERE ${where} ORDER BY json_extract(payload,'$.position')`,...scope)
  ]);
  const actions=results.at(-1)!.results;
  if(actions.some(a=>a.used!==0))return true;
  if(actions.length!==positions.length||actions.some((a,i)=>{
    const p=JSON.parse(a.payload) as Selection;
    return p.position!==i||p.snapshot!==frozen||p.instance!==e.INSTANCE_ID||a.expires_at<=now();
  })) {
    await failed('未删除：相册或选择状态已变化，请重新回复原相册发送 /sc。');
    return true;
  }
  const button=(i:number)=>({text:i?`撤回第 ${i} 项`:'取消',callback_data:'a:'+actions[i].token});
  const keyboard=[];
  for(let i=1;i<=rows.length;i+=3)keyboard.push(positions.slice(i,i+3).map(button));
  keyboard.push([button(0)]);
  const sent=await call(e,`sc:${job.id}:selection`,'sendMessage',{
    chat_id:e.ADMIN_CHAT_ID,message_thread_id:u.thread_id,reply_parameters:{message_id:row.admin_id},
    text:`相册共 ${rows.length} 项，尚未删除。客户端可能总是引用第一项。请按群内原相册顺序选择一项，仅撤回用户端对应消息。15 分钟内有效。`,
    reply_markup:{inline_keyboard:keyboard}
  },{threadVersion:{userId:u.tgid,version:u.binding_version,threadId:u.thread_id!}});
  if(sent.status==='success'&&positive(sent.result?.message_id)) {
    await run(e,`UPDATE callback_actions SET payload=json_set(payload,'$.messageId',?) WHERE ${where}
      AND json_extract(payload,'$.messageId') IS NULL`,sent.result.message_id,...scope);
  } else {
    await failed(sent.status==='failed'?'未删除：相册选择消息发送失败，请检查话题和引用。':'未删除：相册选择消息发送结果未知，不会自动重发。');
  }
  return true;
}

/** Normal admin callback authentication has already run. Re-check the complete
 * snapshot and consume every sibling button atomically. Only the winning
 * update may resume the same operation after an interruption. */
export async function claimAlbumChoice(e:Env,job:Job,u:UserRow,update:TGUpdate,a:Action) {
  const cb=update.callback_query,m=cb?.message,p=JSON.parse(a.payload) as Selection;
  const stamp=update.update_id+1;
  const denied='相册按钮已失效或无权操作。';
  if(!cb||!m||cb.from.is_bot||m.sender_chat||!m.is_topic_message||!m.from?.is_bot||String(m.from.id)!==e.EXPECTED_BOT_ID||
    String(m.chat.id)!==e.ADMIN_CHAT_ID||!u.thread_id||u.thread_id!==m.message_thread_id||job.user_key!==u.tgid||
    job.epoch!==e.RECOVERY_EPOCH||a.kind!=='album_recall'||a.user_id!==u.tgid||a.actor_id!==String(cb.from.id)||
    a.thread_id!==u.thread_id||a.version!==u.binding_version||p.messageId!==m.message_id||p.instance!==e.INSTANCE_ID||
    p.epoch!==e.RECOVERY_EPOCH||!Number.isSafeInteger(p.position)||p.position<0||p.position>10)return denied;
  const anchor=await one<MessageRow>(e,'SELECT * FROM messages WHERE id=? AND user_id=? AND thread_id=?',p.anchor,u.tgid,u.thread_id);
  if(!anchor?.media_group)return denied;
  const rows=await ordered(e,anchor);
  if(rows[0]?.id!==anchor.id||snapshot(rows)!==p.snapshot||p.position>rows.length)return '相册内容或映射已变化，请重新回复原相册发送 /sc。';
  const target=p.position?await one<MessageRow>(e,'SELECT * FROM messages WHERE id=?',rows[p.position-1].id):null;
  if(p.position&&(!target||!validPrivateRow(e,target)||target.user_id!==u.tgid||target.thread_id!==u.thread_id||
    target.admin_id!==rows[p.position-1].admin_id||target.private_id!==rows[p.position-1].private_id||
    target.media_group!==anchor.media_group||target.direction!==anchor.direction||!['in','out'].includes(target.direction)||
    target.business!==1||target.delivery!=='success'))return denied;
  const [,chosen]=await e.DB.batch<{used:number}>([
    stmt(e,`UPDATE callback_actions SET used=CASE WHEN token=? THEN ? ELSE -1 END
      WHERE kind='album_recall' AND used=0 AND user_id=? AND actor_id=? AND thread_id=? AND version=?
      AND json_extract(payload,'$.menu')=? AND json_extract(payload,'$.messageId')=?
      AND EXISTS(SELECT 1 FROM callback_actions WHERE token=? AND used=0 AND expires_at>?)
      AND EXISTS(SELECT 1 FROM users WHERE tgid=? AND thread_id=? AND binding_version=?)`,
      a.token,stamp,u.tgid,a.actor_id,u.thread_id,u.binding_version,p.menu,m.message_id,a.token,now(),u.tgid,u.thread_id,u.binding_version),
    stmt(e,'SELECT used FROM callback_actions WHERE token=?',a.token)
  ]);
  return chosen.results[0]?.used===stamp?{target,position:p.position}:denied;
}

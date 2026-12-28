import type {Env,MessageRow,TGMessage} from './types';
import type {Outcome} from './operations';
import {notify} from './operations';
import {audit,now,one} from './db';
import {latestDelivery} from './delivery-retry';

export const deletionReasons={
  expired:'已超过 Telegram 的 48 小时删除时限',
  denied:'机器人无权删除此私聊消息，请检查私聊权限',
  missing:'Telegram 找不到目标消息，可能已被手动删除，无法确认由本次操作删除',
  restricted:'Telegram 不允许删除这条消息，未提供更具体的原因',
  failed:'Telegram 明确拒绝了删除请求，请查看系统日志中的错误码',
  unavailable:'未确认投递，没有可删除的私聊消息',
  conflict:'私聊映射缺失或冲突，已停止操作',
  cancelled:'绑定或目标状态已变化，请在当前有效话题重新核对',
  unknown:'结果未知，请先人工核实，不会自动重试',
  deleted:'已确认删除',
} as const;
export type DeletionResult=keyof typeof deletionReasons;

export function validPrivateRow(e:Env,row:MessageRow) {
  if(!/^[1-9]\d{0,15}$/.test(row.user_id)||!Number.isSafeInteger(Number(row.user_id))||row.user_id===e.ADMIN_CHAT_ID)return false;
  if(row.direction==='in')return row.source_chat===row.user_id&&row.source_id===row.private_id;
  if(row.direction==='out')return row.source_chat===e.ADMIN_CHAT_ID&&row.source_id===row.admin_id;
  if(row.direction==='system')return row.source_chat===row.user_id&&row.source_id<0;
  return row.direction==='broadcast'&&row.source_chat.startsWith('broadcast:')&&row.source_chat.endsWith(':'+row.user_id);
}

/** A unique mapping can still point to the wrong member if two IDs were
 * swapped. Cross-check the frozen delivery response, including batch order.
 * Earlier releases may have retained a confirmed mapping without a journal. */
export async function deliveryMappingError(e:Env,row:MessageRow):Promise<'conflict'|'unknown'|null> {
  if(row.delivery!=='success')return row.delivery==='unknown'?'unknown':'conflict';
  const {key,method,members}=await latestDelivery({...e,RECOVERY_EPOCH:row.epoch},row);
  const op=await one<{method:string;phase:string;result:string|null}>(e,
    'SELECT method,phase,result FROM operations WHERE op_key=?',`${row.epoch}:${key}`);
  if(!op)return null;
  if(op.phase==='issued'||op.phase==='unknown')return 'unknown';
  if(op.method!==method||op.phase!=='success'||!op.result)return 'conflict';
  try {
    const result=JSON.parse(op.result);
    if(members && (!Array.isArray(result)||result.length!==members.length||new Set(members).size!==members.length||
       new Set(result.map(r=>r?.message_id)).size!==members.length))return 'conflict';
    const target=members?result[members.indexOf(row.id)]:result;
    const inbound=row.direction==='in';
    if(target?.message_id!==(inbound?row.admin_id:row.private_id) ||
       target.chat && String(target.chat.id)!==(inbound?e.ADMIN_CHAT_ID:row.user_id) ||
       inbound && target.message_thread_id!==undefined && target.message_thread_id!==row.thread_id)return 'conflict';
    return null;
  } catch {return 'conflict';}
}

async function privateSentAt(e:Env,row:MessageRow):Promise<number|null> {
  if(row.direction==='in') {
    const message=JSON.parse(row.payload) as TGMessage;
    return message.date>0?message.date*1000:null;
  }
  // Admin creation time can precede delivery by hours, e.g. a later retry.
  // A confirmed send time is a conservative upper bound on private delivery.
  const {key}=await latestDelivery({...e,RECOVERY_EPOCH:row.epoch},row);
  const result=await one<{updated_at:number}>(e,"SELECT updated_at FROM operations WHERE op_key=? AND phase='success'",`${row.epoch}:${key}`);
  return result?.updated_at??null;
}
export async function deletionResult(e:Env,row:MessageRow,outcome:Outcome):Promise<DeletionResult> {
  if(outcome.status==='success')return outcome.result===true?'deleted':'unknown';
  if(outcome.status==='unknown')return 'unknown';
  if(outcome.reason==='cancelled_by_state')return 'cancelled';
  if(/message (?:to delete )?not found|message_id_invalid|message identifier is not specified/i.test(outcome.reason))return 'missing';
  if(outcome.code===403||/not enough rights|permission|forbidden|chat_admin_required/i.test(outcome.reason))return 'denied';
  if(/too old|48 hours|delete time expired/i.test(outcome.reason))return 'expired';
  if(/can't be deleted|cannot be deleted|can't delete|message_delete_forbidden/i.test(outcome.reason)) {
    const sent=await privateSentAt(e,row);
    return sent!==null && now()-sent>=48*3600_000?'expired':'restricted';
  }
  return 'failed';
}

/** Outcome details stay on the administrator side. A rejected notice must
 * remain observable even if the topic itself is no longer writable. */
export async function deletionNotice(e:Env,key:string,thread:number|null,text:string) {
  const outcome=await notify(e,key,thread,text);
  if(outcome.status!=='success')await audit(e,'deletion_notice_exception',{status:outcome.status,code:outcome.code});
}

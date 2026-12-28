import type {Env, Job, MessageRow, Params, TGMessage, TGUpdate, UserRow} from './types';
import {all, audit, enqueue, now, one, run, setting, stmt, user, wakeWork} from './db';
import {call, notify, recoverIssuedDelete, RetryLater, type IssueGuard, type Outcome} from './operations';
import {ensureThread, ensureUser, scheduleCard, ensureInitialCardReady} from './admin';
import {matchBlockRules} from './block-rules';
import {setBlocked} from './moderation';
import {DEFAULT_FIXED_TEXT} from './settings';
import {deletionNotice,deletionReasons,deletionResult,deliveryMappingError,validPrivateRow,type DeletionResult} from './deletion';
import {syncReceipt} from './receipts';
import {commitEdit,longCaption,longCaptionHint,planHistory,sameMedia} from './edit-history';
import {offerAlbumChoice} from './album-recall';
import {internalForward, admittedBindingMatches, albumMemberBindingMatches,privateAdmissionMatches} from './security';
import {bindRetryNotice, deliveryRetryButton, latestDelivery, type DeliveryAttempt} from './delivery-retry';
export {handleReaction} from './receipts';

type WaitUntil = (promise: Promise<unknown>) => void;
const CLEAR_LIMIT = 2;
const CLEAR_BUDGET_MS = 2000;
const ALBUM_QUIET_MS = 1200;
const authorised = (e: Env, m: TGMessage) => String(m.chat.id) === e.ADMIN_CHAT_ID && !m.sender_chat && !m.from?.is_bot && e.ADMIN_IDS.split(',').map(x => x.trim()).includes(String(m.from?.id));
const groupKey = (m: TGMessage) => `${m.chat.id}:${m.media_group_id}`;
const sourceVersion = (job: Job) => {
  const payload = JSON.parse(job.payload) as {update?: TGUpdate; update_id?: number};
  return payload.update?.update_id ?? payload.update_id ?? job.id;
};

/** A pre-upgrade job may already have crossed Telegram's side-effect boundary
 * without recording its message mapping. A newly added rule must not replace
 * that recovery with a blocked row and discard the confirmed/unknown result. */
async function moderationDeliveryStarted(e:Env,row:MessageRow,job:Job,edited=false):Promise<boolean> {
 const keys=edited?[`edit:${row.id}:${sourceVersion(job)}`]:[`send:${row.id}`,`send:${row.id}:without-reply`,`fixed:${row.id}`];
 return !!await one(e,`SELECT op_key FROM operations WHERE op_key IN (${keys.map(()=>'?').join(',')}) AND phase IN ('issued','success','unknown') LIMIT 1`,...keys.map(key=>`${e.RECOVERY_EPOCH}:${key}`));
}
async function sealModerationDecision(e:Env,job:Job,members?:number[]) {
 await run(e,members
  ?"UPDATE jobs SET payload=json_set(payload,'$.moderationChecked',json('true'),'$.moderationAlbumChecked',json(?)) WHERE id=?"
  :"UPDATE jobs SET payload=json_set(payload,'$.moderationChecked',json('true')) WHERE id=?",...(members?[JSON.stringify(members),job.id]:[job.id]));
}

function media(m: TGMessage, toAdmin=false): Params | null {
  const file = m.photo?.at(-1)?.file_id;
  const entry = file ? ['photo', file] : m.video ? ['video', m.video.file_id] : m.audio ? ['audio', m.audio.file_id] : m.animation ? ['animation', m.animation.file_id] : m.document ? ['document', m.document.file_id] : null;
  if (!entry) return null;
  if(toAdmin&&longCaption(m))return {type:entry[0],media:entry[1],caption:longCaptionHint};
  return {type: entry[0], media: entry[1], ...(m.caption !== undefined ? {caption: m.caption} : {}), ...(m.caption_entities ? {caption_entities: m.caption_entities} : {})};
}

function knownMessageId(result: unknown): number | null {
  if (!result || typeof result !== 'object') return null;
  const id = (result as {message_id?: unknown}).message_id;
  return typeof id === 'number' && Number.isSafeInteger(id) && id > 0 ? id : null;
}

async function recordOutcome(e: Env, row: MessageRow, outcome: Outcome, thread: number | null, id: number | null = null) {
  const status = outcome.status === 'success' && id === null ? 'unknown' : outcome.status === 'failed' && outcome.code === 409 && outcome.reason === 'cancelled_by_state' ? 'suppressed' : outcome.status;
  await run(e, 'UPDATE messages SET delivery=?,admin_id=COALESCE(?,admin_id),private_id=COALESCE(?,private_id),thread_id=? WHERE id=?', status, row.direction === 'in' ? id : null, row.direction === 'out' ? id : null, thread, row.id);
}

/** A ban stops new content, but cannot erase a send that already crossed the
 * external side-effect boundary. Recover only its existing journal using an
 * impossible binding guard and no content params: even a simultaneous unblock
 * must never turn this reconciliation into a fresh Telegram send. */
async function reconcileBlockedInbound(e:Env,row:MessageRow,waitUntil?:WaitUntil):Promise<boolean> {
  if(row.direction!=='in'||row.epoch!==e.RECOVERY_EPOCH)return false;
  const delivery=await latestDelivery(e,row);
  const ledger=await one(e,"SELECT op_key FROM operations WHERE op_key=? AND phase IN ('issued','success','unknown')",`${e.RECOVERY_EPOCH}:${delivery.key}`);
  if(!ledger)return false;
  const ids=delivery.members??[row.id];
  let outcome=await call(e,delivery.key,delivery.method,{}, {messageIds:ids,threadVersion:{userId:row.user_id,version:-1}});
  if(delivery.members) {
    const batch=await one<{thread_id:number|null;members:string}>(e,'SELECT thread_id,members FROM media_batches WHERE batch_key=?',delivery.key);
    if(!batch)return false;
    const members=await all<MessageRow>(e,"SELECT * FROM messages WHERE id IN (SELECT value FROM json_each(?)) AND user_id=? AND direction='in' AND epoch=? ORDER BY source_id",batch.members,row.user_id,e.RECOVERY_EPOCH);
    const mapping=outcome.status==='success'&&Array.isArray(outcome.result)?outcome.result.map(knownMessageId):[];
    if(outcome.status==='success'&&(members.length!==delivery.members.length||mapping.length!==members.length||mapping.some(id=>id===null)||new Set(mapping).size!==members.length))outcome={status:'unknown',reason:'相册恢复结果无法完整对应，禁止猜测映射或重发'};
    const cancelled=outcome.status==='failed'&&outcome.reason==='cancelled_by_state';
    await e.DB.batch([
      ...members.map((member,index)=>stmt(e,'UPDATE messages SET delivery=?,admin_id=COALESCE(?,admin_id),thread_id=? WHERE id=?',cancelled?'blocked':outcome.status,outcome.status==='success'?mapping[index]:null,batch.thread_id,member.id)),
      stmt(e,"UPDATE media_batches SET state='done' WHERE batch_key=?",delivery.key)
    ]);
    for(const member of members)await deliveryNotice(e,{...member,thread_id:batch.thread_id},outcome,waitUntil);
  } else {
    const id=outcome.status==='success'?knownMessageId(outcome.result):null;
    if(outcome.status==='success'&&id===null)outcome={status:'unknown',reason:'Telegram 恢复结果缺少有效消息 ID'};
    if(outcome.status==='failed'&&outcome.reason==='cancelled_by_state')await run(e,"UPDATE messages SET delivery='blocked' WHERE id=?",row.id);
    else await recordOutcome(e,row,outcome,row.thread_id,id);
    await deliveryNotice(e,row,outcome,waitUntil);
  }
  return true;
}

async function deliveryNotice(e: Env, row: MessageRow, outcome: Outcome, waitUntil?: WaitUntil) {
  if (outcome.status === 'success') return;
  if (outcome.status === 'failed' && outcome.reason === 'cancelled_by_state') return;
  const delivery = await latestDelivery(e,row);
  const opKey = `${e.RECOVERY_EPOCH}:${delivery.key}`;
  if (!await one(e, "SELECT id FROM audit_logs WHERE event=? AND json_extract(detail,'$.message')=? AND (json_extract(detail,'$.opKey')=? OR (?=0 AND json_extract(detail,'$.opKey') IS NULL)) LIMIT 1",`delivery_${outcome.status}`,row.id,opKey,delivery.attempt?.attempt??0)) await audit(e, `delivery_${outcome.status}`, {message: row.id, direction: row.direction, code: outcome.code, reason: outcome.reason,opKey},waitUntil);
  if (row.direction !== 'out') return;
  const text = outcome.status === 'unknown' ? '发生未知情况：投递结果未知，内容不会自动重发。' : /bot was blocked by the user/i.test(outcome.reason) ? '对方已拉黑机器人' : `未送达，请重试。${outcome.reason ? `原因：${outcome.reason}` : ''}`;
  const noticeKey = `delivery-notice:${row.id}${delivery.attempt?`:attempt:${delivery.attempt.attempt}`:''}`;
  await enqueue(e, `notice:${row.id}`, 'delivery-notice', {rowId:row.id,status:outcome.status,text,opKey}, noticeKey);
  const wake = wakeWork(e, `notice:${row.id}`);
  if (waitUntil) waitUntil(wake); else await wake;
}

/** A notification retry must not run the original content job again. */
export async function handleDeliveryNotice(e: Env, job: Job,waitUntil?:WaitUntil): Promise<void> {
  const p = JSON.parse(job.payload) as {rowId:number;status:string;text:string;opKey?:string};
  const row = await one<MessageRow>(e, 'SELECT * FROM messages WHERE id=?',p.rowId);
  if (!row || row.direction !== 'out' || row.epoch !== e.RECOVERY_EPOCH || row.delivery !== p.status || !['failed','unknown'].includes(p.status) || typeof p.text !== 'string') return;
  const delivery = await latestDelivery(e,row);
  if (!p.opKey && delivery.attempt) return;
  if (p.opKey && p.opKey!==`${e.RECOVERY_EPOCH}:${delivery.key}`) return;
  const button = p.status==='failed' ? await deliveryRetryButton(e,row) : null;
  const outcome = await notify(e, job.dedupe, row.thread_id, p.text,button?{reply_markup:button.reply_markup}:{});
  if (button && outcome.status==='success') await bindRetryNotice(e,button.token,knownMessageId(outcome.result)??0);
  if (outcome.status !== 'success') await audit(e, 'delivery_notice_exception', {message:row.id,status:outcome.status,code:outcome.code},waitUntil);
}

/** Recover a crash between recording a terminal delivery and queuing its
 * administrator notice. Read the ledger only; no content request is issued. */
async function restoreDeliveryNotice(e: Env, row: MessageRow, waitUntil?: WaitUntil) {
  if (row.direction !== 'out' || !['failed','unknown'].includes(row.delivery)) return;
  const delivery = await latestDelivery(e,row);
  if (await one(e,'SELECT id FROM jobs WHERE dedupe=?',`delivery-notice:${row.id}${delivery.attempt?`:attempt:${delivery.attempt.attempt}`:''}`)) return;
  const ledger = await one<{phase:string;reason:string|null;code:number|null}>(e,'SELECT phase,reason,code FROM operations WHERE op_key=?',`${e.RECOVERY_EPOCH}:${delivery.key}`);
  if (delivery.attempt && ledger?.phase!==row.delivery) return;
  await deliveryNotice(e,row,{status:row.delivery as 'failed'|'unknown',reason:ledger?.reason??'请查看持久操作记录',code:ledger?.code??undefined},waitUntil);
}

async function replyParameters(e: Env, row: MessageRow, m: TGMessage,waitUntil?:WaitUntil): Promise<Params> {
  if (!m.reply_to_message) return {};
  if (String(m.reply_to_message.chat.id) !== row.source_chat) return {};
  // Telegram attaches the topic-created service root to ordinary forum
  // messages. It has no business quote to map or missing-quote audit to wake.
  if (row.direction === 'out' && m.is_topic_message && m.message_thread_id === row.thread_id && m.reply_to_message.message_id === m.message_thread_id && m.reply_to_message.forum_topic_created && !('quote' in m) && !('external_reply' in m)) return {};
  const column = row.direction === 'in' ? 'private_id' : 'admin_id';
  const targets = await all<MessageRow>(e, `SELECT * FROM messages WHERE user_id=? AND ${column}=? LIMIT 2`, row.user_id, m.reply_to_message.message_id);
  const target = targets.length===1 ? targets[0] : null;
  const targetId = row.direction === 'in' ? target?.admin_id : target?.private_id;
  if (!target || !targetId || !validPrivateRow(e,target) || target.delivery!=='success' || target.tombstone || target.deletion !== 'none' || target.thread_id !== row.thread_id) {
    await audit(e, 'reply_fallback', {message: row.id, reason: '映射缺失、目标已删除或不属于当前话题'},waitUntil);
    return {};
  }
  return {reply_parameters: {message_id: targetId, allow_sending_without_reply: true}};
}

async function copyOne(e: Env, row: MessageRow, m: TGMessage, u: UserRow, retry?:DeliveryAttempt, waitUntil?: WaitUntil) {
  const current = await one<MessageRow>(e, 'SELECT * FROM messages WHERE id=?', row.id);
  if (!current || current.tombstone || current.deletion !== 'none') return;
  const chatId = row.direction === 'in' ? e.ADMIN_CHAT_ID : u.tgid;
  const targetThread = row.thread_id ?? u.thread_id;
  // Save routing before issuing a request so a returned result can be recovered
  // against the actual destination even after a concurrent binding switch.
  if (row.thread_id === null) await run(e, 'UPDATE messages SET thread_id=? WHERE id=?', targetThread, row.id);
  // A server-side copy can already contain a later, not-yet-moderated edit.
  // Freeze inbound text/caption at admission. Preserve a pre-upgrade operation's
  // method for journal recovery, including a prior reply fallback.
  const baseKey = retry?.op_key??`send:${row.id}`;
  const prior = await all<{op_key:string;method:string}>(e,'SELECT op_key,method FROM operations WHERE op_key IN (?,?)',`${e.RECOVERY_EPOCH}:${baseKey}`,`${e.RECOVERY_EPOCH}:${baseKey}:without-reply`);
  const fallback = prior.find(p=>p.op_key.endsWith(':without-reply'));
  const sendKey = fallback?`${baseKey}:without-reply`:baseKey;
  const snapshot=row.direction==='in' && m.text!==undefined && (fallback??prior[0])?.method!=='copyMessage';
  const method=snapshot?'sendMessage':'copyMessage';
  const params: Params = snapshot
    ? {chat_id:chatId,text:m.text,entities:m.entities,link_preview_options:{is_disabled:true}}
    : {chat_id: chatId, from_chat_id: row.source_chat, message_id: row.source_id};
  if(row.direction==='in' && !m.text && (media(m)||m.voice)) {
    if(longCaption(m))params.caption=longCaptionHint;
    else {params.caption=m.caption??'';params.caption_entities=m.caption_entities;}
  }
  if (row.direction === 'in') params.message_thread_id = targetThread;
  Object.assign(params, await replyParameters(e, {...row, thread_id: targetThread}, m,waitUntil));
  const guard = {messageIds: [row.id], threadVersion: {userId: u.tgid, version: retry?.binding_version??u.binding_version, threadId: targetThread ?? undefined},...(row.direction==='in'?{unblockedUser:u.tgid}:{}),...(retry?{deliveryRetry:{messageId:row.id,attempt:retry.attempt,actorId:retry.actor_id,userId:retry.user_id,threadId:retry.thread_id,bindingVersion:retry.binding_version,priorOpKey:retry.prior_op_key}}:{})};
  // A previously issued no-reply fallback remains the authoritative attempt
  // even if the quoted target disappeared before this job resumed.
  if (fallback) delete params.reply_parameters;
  let outcome = await call(e, sendKey, method, params, guard);
  // Reply targets can disappear after the mapping check. Telegram explicitly rejected
  // this request, so a single fallback without a reply cannot duplicate delivery.
  if (outcome.status === 'failed' && /reply.*(?:not found|deleted)|message to be replied not found/i.test(outcome.reason) && params.reply_parameters) {
    delete params.reply_parameters;
    await audit(e, 'reply_fallback', {message: row.id, reason: 'Telegram 拒绝引用目标'},waitUntil);
    outcome = await call(e, `${baseKey}:without-reply`, method, params, guard);
  }
  const id = outcome.status === 'success' ? knownMessageId(outcome.result) : null;
  if (outcome.status === 'success' && id === null) outcome = {status: 'unknown', reason: 'Telegram 返回缺少有效消息 ID'};
  await recordOutcome(e, row, outcome, targetThread, id);
  if (retry) await run(e,'UPDATE delivery_attempts SET state=? WHERE message_id=? AND attempt=?',outcome.status==='failed'&&outcome.reason==='cancelled_by_state'?'suppressed':outcome.status,row.id,retry.attempt);
  if (row.direction === 'out') await syncReceipt(e, row.id, false, waitUntil);
  await deliveryNotice(e, {...row, thread_id: targetThread}, outcome, waitUntil);
}

/** The new attempt runs in the same user's ordered business lane. A stale
 * reservation can recover its journal, but final guards forbid a new send. */
export async function handleDeliveryRetry(e:Env,job:Job,waitUntil?:WaitUntil):Promise<void> {
  const p = JSON.parse(job.payload) as {rowId:number;attempt:number};
  const attempt = await one<DeliveryAttempt>(e,'SELECT * FROM delivery_attempts WHERE message_id=? AND attempt=? AND epoch=?',p.rowId,p.attempt,e.RECOVERY_EPOCH);
  const row = attempt ? await one<MessageRow>(e,'SELECT * FROM messages WHERE id=?',attempt.message_id) : null;
  if (!attempt || !row || job.epoch!==e.RECOVERY_EPOCH || job.user_key!==attempt.user_id || row.user_id!==attempt.user_id || row.direction!=='out' || row.media_group || row.epoch!==e.RECOVERY_EPOCH) return;
  if ((await latestDelivery(e,row)).attempt?.attempt!==attempt.attempt) return;
  if (row.tombstone || row.deletion!=='none') {
    await recoverPrivateTarget(e,row);
    const delivery=await latestDelivery(e,row);
    const ledger=await one<{phase:string;reason:string|null}>(e,'SELECT phase,reason FROM operations WHERE op_key=?',`${e.RECOVERY_EPOCH}:${delivery.key}`);
    const state=ledger?.phase==='success'?'success':ledger?.phase==='unknown'?'unknown':ledger?.phase==='failed'&&ledger.reason!=='cancelled_by_state'?'failed':'suppressed';
    await run(e,'UPDATE delivery_attempts SET state=? WHERE message_id=? AND attempt=?',state,row.id,attempt.attempt);
    return;
  }
  const u = await user(e,row.user_id);
  if (!u) return;
  await copyOne(e,row,JSON.parse(row.payload) as TGMessage,u,attempt,waitUntil);
}

async function albumStatus(e: Env, row: MessageRow, deleting: boolean, scope: string, waitUntil?: WaitUntil) {
  const rows = await all<MessageRow>(e, 'SELECT * FROM messages WHERE user_id=? AND direction=? AND source_chat=? AND media_group=? ORDER BY source_id', row.user_id, row.direction, row.source_chat, row.media_group);
  const anchor = rows.find(r => r.admin_id !== null);
  if (!anchor?.admin_id || !rows.length) return;
  if (!deleting) for (const member of rows) await restoreDeliveryNotice(e,member,waitUntil);
  const success = rows.filter(r => deleting ? r.deletion === 'deleted' : r.delivery === 'success').length;
  const pending = rows.some(r => deleting ? r.deletion === 'none' : r.delivery === 'pending');
  if (success === rows.length) {
    if (deleting || row.direction === 'out') await syncReceipt(e, anchor.id, false, waitUntil);
  } else if (!pending || deleting) {
    // Incoming albums never receive a delivery marker. Outgoing albums may
    // retain a legacy successful mark from before receipt tracking existed.
    if (deleting || row.direction === 'out') await syncReceipt(e, anchor.id, deleting && row.direction === 'out', waitUntil);
    const unknown = rows.filter(r => deleting ? r.deletion === 'unknown' : r.delivery === 'unknown').length;
    await (deleting?deletionNotice:notify)(e, `${scope}:album-summary:${success}:${unknown}:${rows.length}`, anchor.thread_id, `相册${deleting ? '删除' : '投递'}：已确认${success}/${rows.length}，未知${unknown}，其余${rows.length - success - unknown}。${deleting ? '仅处理选定条目，群内原件和历史保留。' : ''}`);
  }
}

async function album(e: Env, job: Job, row: MessageRow, m: TGMessage, u: UserRow, waitUntil?: WaitUntil) {
  const key = groupKey(m);
  await run(e, 'INSERT OR IGNORE INTO media_groups(group_key,user_id,direction,due_at) VALUES(?,?,?,?)', key, u.tgid, row.direction, row.received_at + ALBUM_QUIET_MS);
  const group = await one<{due_at: number}>(e, 'SELECT due_at FROM media_groups WHERE group_key=?', key);
  if (group && group.due_at > now()) throw new RetryLater(group.due_at);
  const savedBatch = await one<{batch_key: string; members: string; thread_id: number | null}>(e, "SELECT batch_key,members,thread_id FROM media_batches WHERE group_key=? AND state='pending' ORDER BY rowid LIMIT 1", key);
  let members = savedBatch ? await all<MessageRow>(e, 'SELECT * FROM messages WHERE id IN (SELECT value FROM json_each(?)) ORDER BY source_id', savedBatch.members) : await all<MessageRow>(e, "SELECT * FROM messages WHERE user_id=? AND direction=? AND source_chat=? AND media_group=? AND delivery='pending' AND tombstone=0 AND deletion='none' ORDER BY source_id LIMIT 10", u.tgid, row.direction, row.source_chat, m.media_group_id);
  let admitted = true;
  {
    const matches = await Promise.all(members.map(member => albumMemberBindingMatches(e, member, u)));
    admitted = matches.every(Boolean);
    if (!savedBatch) {
      for (const [index,member] of members.entries()) if (!matches[index]) await run(e, "UPDATE messages SET delivery='suppressed' WHERE id=? AND delivery='pending'",member.id);
      members = members.filter((_member,index) => matches[index]);
      admitted = true;
    }
  }
  if (!members.length) {
    await albumStatus(e, row, false, `album:${key}`, waitUntil);
    return;
  }
  // Check every collected caption before issuing any part of an incoming album.
  // Captions on later members must not let earlier uncaptioned photos through.
  if(row.direction==='in') {
    const sealed=await one<{members:string|null}>(e,"SELECT json_extract(payload,'$.moderationAlbumChecked') members FROM jobs WHERE id=?",job.id);
    const decided=new Set<number>(sealed?.members?JSON.parse(sealed.members) as number[]:[]);
    // A frozen batch retains the policy decision made before its first send.
    // Legacy individual-copy fallbacks may instead prove that boundary through
    // their ledger. Recover those results before considering later rule edits.
    const started=!!savedBatch||(await Promise.all(members.map(member=>moderationDeliveryStarted(e,member,job)))).some(Boolean);
    if(!started)for(const member of members) {
      if(decided.has(member.id))continue;
      const rule=await matchBlockRules(e,JSON.parse(member.payload) as TGMessage);
      if(rule) {
        await setBlocked(e,job,u.tgid,true,{source:'rule',rule,messageId:member.id},waitUntil);
        const blocked=await user(e,u.tgid);
        if(blocked)await scheduleCard(e,job,blocked,false,waitUntil);
        return;
      }
    }
    await sealModerationDecision(e,job,members.map(member=>member.id));
  }
  const mediaItems = members.map(r => media(JSON.parse(r.payload) as TGMessage,row.direction==='in'));
  const types = mediaItems.map(x => x?.type);
  const compatible = mediaItems.every(x => x !== null) && (types.every(t => t === 'photo' || t === 'video') || types.every(t => t === 'audio') || types.every(t => t === 'document'));
  if (members.length < 2 || !compatible) {
    for (const member of members) await copyOne(e, member, JSON.parse(member.payload) as TGMessage, u, undefined, waitUntil);
  } else {
    const batchKey = savedBatch?.batch_key ?? `album-send:${key}:${members.map(r => r.id).join(',')}`;
    const targetThread = savedBatch?.thread_id ?? u.thread_id;
    if (!savedBatch) await run(e, 'INSERT OR IGNORE INTO media_batches(batch_key,group_key,members,thread_id) VALUES(?,?,?,?)', batchKey, key, JSON.stringify(members.map(r => r.id)), targetThread);
    const params: Params = {chat_id: row.direction === 'in' ? e.ADMIN_CHAT_ID : u.tgid, media: mediaItems};
    if (row.direction === 'in') params.message_thread_id = targetThread;
    Object.assign(params, await replyParameters(e, {...members[0], thread_id: targetThread}, JSON.parse(members[0].payload) as TGMessage,waitUntil));
    // A frozen batch must keep its original membership for journal recovery.
    // An invalid admission version forbids new side effects, while call() and
    // the Bot journal can still return an already confirmed batch mapping.
    let outcome = await call(e, batchKey, 'sendMediaGroup', params, {messageIds: members.map(r => r.id), threadVersion: {userId: u.tgid, version: admitted ? u.binding_version : -1, threadId: targetThread ?? undefined},...(row.direction==='in'?{unblockedUser:u.tgid}:{})});
    const ids = outcome.status === 'success' && Array.isArray(outcome.result) ? outcome.result.map(knownMessageId) : [];
    if (outcome.status === 'success' && (ids.length !== members.length || ids.some(id => id === null) || new Set(ids).size!==members.length)) outcome = {status: 'unknown', reason: '相册返回数量或消息 ID 无法对应，禁止猜测映射或重发'};
    await e.DB.batch([
      ...members.map((member, i) => stmt(e, 'UPDATE messages SET delivery=?,admin_id=COALESCE(?,admin_id),private_id=COALESCE(?,private_id),thread_id=? WHERE id=?', outcome.status === 'failed' && outcome.reason === 'cancelled_by_state' ? 'suppressed' : outcome.status, row.direction === 'in' && outcome.status === 'success' ? ids[i] : null, row.direction === 'out' && outcome.status === 'success' ? ids[i] : null, targetThread, member.id)),
      stmt(e, "UPDATE media_batches SET state='done' WHERE batch_key=?", batchKey),
    ]);
    if (row.direction === 'out') await syncReceipt(e, row.id, false, waitUntil);
    for (let i = 0; i < members.length; i++) {
      await deliveryNotice(e, {...members[i], thread_id: targetThread}, outcome, waitUntil);
    }
  }
  await albumStatus(e, row, false, `album:${key}`, waitUntil);
}

async function sendLongCaption(e:Env,row:MessageRow,key:string,m:TGMessage,guard:IssueGuard) {
  const content=longCaption(m);
  if(!content||!row.thread_id||!row.admin_id||row.direction!=='in')return null;
  const params:Params={chat_id:e.ADMIN_CHAT_ID,message_thread_id:row.thread_id,
    reply_parameters:{message_id:row.admin_id},protect_content:true,link_preview_options:{is_disabled:true},...content};
  let outcome=await call(e,key,'sendMessage',params,guard);
  if(outcome.status==='failed'&&outcome.code===400&&/entit|custom emoji/i.test(outcome.reason)) {
    delete params.entities;
    outcome=await call(e,key+':plain','sendMessage',params,guard);
  }
  if(outcome.status==='failed'&&outcome.reason==='cancelled_by_state')return null;
  const id=outcome.status==='success'?knownMessageId(outcome.result):null;
  if(!id)await notify(e,key+':notice',row.thread_id,outcome.status==='failed'?'超长说明未能展示，请检查话题权限。':'超长说明展示结果未知，不会重复发送。');
  return id;
}

async function initialLongCaption(e:Env,id:number,m:TGMessage,u:UserRow) {
  if(!longCaption(m))return;
  const row=await one<MessageRow>(e,`SELECT * FROM messages WHERE id=? AND direction='in' AND user_id=? AND thread_id=? AND version=0
    AND delivery='success' AND tombstone=0 AND deletion='none' AND long_caption_id IS NULL`,id,u.tgid,u.thread_id);
  if(!row||!row.thread_id)return;
  const longId=await sendLongCaption(e,row,`send:${id}:long-caption`,m,{messageIds:[id],unblockedUser:u.tgid,
    threadVersion:{userId:u.tgid,version:u.binding_version,threadId:row.thread_id}});
  if(longId)await run(e,'UPDATE messages SET long_caption_id=? WHERE id=? AND version=0 AND tombstone=0',longId,id);
}

async function edit(e: Env, job: Job, row: MessageRow | null, m: TGMessage, u: UserRow,waitUntil?:WaitUntil) {
  if (!row || row.delivery === 'pending') {
    await run(e, "UPDATE jobs SET state='waiting',due_at=? WHERE id=?", now() + 1000, job.id);
    return;
  }
  const inbound=row.direction==='in';
  if (row.tombstone || row.deletion !== 'none' || row.delivery !== 'success' || row.thread_id !== u.thread_id || !row.thread_id ||
      row.user_id!==u.tgid || !row.admin_id || !row.private_id || (inbound && u.blocked)) return;
  const previous = JSON.parse(row.payload) as TGMessage;
  const updateId = sourceVersion(job);
  const editDate = m.edit_date ?? m.date;
  const previousDate = previous.edit_date ?? previous.date;
  if (editDate < previousDate || (editDate === previousDate && updateId <= row.version)) return;
  const key=`edit:${row.id}:${updateId}`;
  const plan=inbound?await planHistory(e,row,previous,m):null;
  if(inbound&&!plan) {
    // Advance the ordering watermark even for a redundant Telegram update.
    await commitEdit(e,row,m,updateId);
    return;
  }
  const params: Params = {chat_id: inbound ? e.ADMIN_CHAT_ID : u.tgid, message_id: inbound ? row.admin_id : row.private_id};
  const guard:IssueGuard={messageIds:[row.id],threadVersion:{userId:u.tgid,version:u.binding_version,threadId:row.thread_id},...(inbound?{unblockedUser:u.tgid}:{})};
  let method: string;
  if (m.text !== undefined) {
    method='editMessageText';
    params.text=plan?.display.text??m.text;
    params.entities=plan?.display.entities??m.entities;
    if(inbound)params.link_preview_options={is_disabled:true};
  } else {
    const caption=plan?.display.text??m.caption??'';
    const caption_entities=plan?.display.entities??m.caption_entities;
    const inputMedia=media(m);
    if(inputMedia && !sameMedia(previous,m)) {
      method='editMessageMedia';
      params.media={...inputMedia,caption,caption_entities};
    } else if(inputMedia || m.voice || m.caption!==undefined || previous.caption!==undefined) {
      method='editMessageCaption';
      Object.assign(params,{caption,caption_entities});
    } else {
      await audit(e,'edit_unsupported',{message:row.id},waitUntil);
      await notify(e,key+':unsupported',row.thread_id,'该消息类型不支持编辑同步，保留已有副本。');
      return;
    }
  }
  let outcome=await call(e,key,method,params,guard);
  // Retry only explicit entity validation failures. Never retry an unknown
  // effect. Preserve our own strike even when a custom source entity is invalid.
  if(plan && outcome.status==='failed' && outcome.code===400 && /entit|custom emoji/i.test(outcome.reason)) {
    const safe=plan.display.entities.filter(entity=>entity.type==='strikethrough'&&entity.offset===0&&plan.retired&&!plan.archive);
    if(params.media)(params.media as Params).caption_entities=safe;
    else params[method==='editMessageText'?'entities':'caption_entities']=safe;
    outcome=await call(e,key+':format',method,params,guard);
  }
  if(outcome.status==='failed'&&outcome.reason==='cancelled_by_state')return;
  let archiveStatus:string|undefined;
  if(plan?.archive) {
    const history={chat_id:e.ADMIN_CHAT_ID,link_preview_options:{is_disabled:true},...plan.archive};
    const archived=row.long_caption_id&&longCaption(previous)
      ?await call(e,key+':history','editMessageText',{...history,message_id:row.long_caption_id},guard)
      :await call(e,key+':history','sendMessage',{...history,message_thread_id:row.thread_id,
        reply_parameters:{message_id:row.admin_id},protect_content:true},guard);
    if(archived.status==='failed'&&archived.reason==='cancelled_by_state')return;
    archiveStatus=archived.status;
    if(archiveStatus!=='success') {
      await audit(e,'edit_history_exception',{message:row.id,status:archiveStatus},waitUntil);
      await notify(e,key+':history-notice',row.thread_id,archiveStatus==='unknown'?'超长编辑历史的展示结果未知，已保留记录，不会重复发送。':'超长编辑历史未能展示，已保留记录。');
    }
  }
  if(outcome.status!=='success' && !/message is not modified/i.test(outcome.reason)) {
    await notify(e,key+':notice',row.thread_id,outcome.status==='unknown'?'编辑同步结果未知，不会重发原消息。':'编辑未同步，请检查目标消息、格式或机器人权限。');
    await audit(e,`edit_${outcome.status}`,{message:row.id,code:outcome.code},waitUntil);
  }
  const overflowId=plan?.overflow?await sendLongCaption(e,row,key+':long-caption',m,guard):null;
  await commitEdit(e,row,m,updateId,plan,archiveStatus,overflowId);
}

async function fixedReply(e: Env, row: MessageRow, m: TGMessage, command: string,waitUntil?:WaitUntil) {
  const template = await setting(e, command === 'start' ? 'start_text' : 'help_text', DEFAULT_FIXED_TEXT[command === 'start' ? 'start' : 'help']);
  const name = [m.from?.first_name, m.from?.last_name].filter(Boolean).join(' ') || row.user_id;
  const text = template.replace(/\{(?:name|first_name|last_name|username|tgid)\}/g, token => ({'{name}': name, '{first_name}': m.from?.first_name ?? '', '{last_name}': m.from?.last_name ?? '', '{username}': m.from?.username ? `@${m.from.username}` : '未设置', '{tgid}': row.user_id}[token] ?? token));
  // Reserve the reply before sending. A concurrent clear captures this row, or
  // attaches it to the already captured command's batch before any API call.
  await e.DB.batch([
    stmt(e, "INSERT OR IGNORE INTO messages(user_id,direction,source_chat,source_id,business,received_at,payload,epoch) VALUES(?,?,?, ?,0,?,?,?)", row.user_id, 'system', row.user_id, -row.id, now(), JSON.stringify({text}), row.epoch),
    stmt(e, 'UPDATE messages SET tombstone=(SELECT tombstone FROM messages WHERE id=?) WHERE source_chat=? AND source_id=?', row.id, row.user_id, -row.id),
    stmt(e, 'INSERT OR IGNORE INTO deletion_items(batch_id,message_id) SELECT d.batch_id,m.id FROM deletion_items d JOIN messages m ON m.source_chat=? AND m.source_id=? WHERE d.message_id=?', row.user_id, -row.id, row.id),
  ]);
  const reply = await one<MessageRow>(e, 'SELECT * FROM messages WHERE source_chat=? AND source_id=?', row.user_id, -row.id);
  if (!reply || reply.tombstone) return;
  const outcome = await call(e, `fixed:${row.id}`, 'sendMessage', {chat_id: row.user_id, text}, {messageIds: [row.id, reply.id],unblockedUser:row.user_id});
  if (outcome.status === 'success') {
    const id = knownMessageId(outcome.result);
    if (id) await run(e, "UPDATE messages SET private_id=?,delivery='success' WHERE id=?", id, reply.id);
    else {await run(e, "UPDATE messages SET delivery='unknown' WHERE id=?", reply.id); await audit(e, 'fixed_reply_unknown', {message: row.id},waitUntil);}
  } else {await run(e, 'UPDATE messages SET delivery=? WHERE id=?', outcome.status, reply.id); await audit(e, `fixed_reply_${outcome.status}`, {message: row.id, code: outcome.code},waitUntil);}
  await run(e, "UPDATE messages SET business=0,delivery='ignored' WHERE id=?", row.id);
}

/** Handles only persisted business messages. Administrative commands are routed first. */
export async function handleMessage(e: Env, job: Job, m: TGMessage, edited: boolean, waitUntil?:(promise:Promise<unknown>)=>void): Promise<void> {
  if (internalForward(e, m)) return;
  const privateChat = m.chat.type === 'private' && String(m.chat.id) === String(m.from?.id) && !m.from?.is_bot;
  if (!privateChat && !authorised(e, m)) return;
  let row = await one<MessageRow>(e, 'SELECT * FROM messages WHERE source_chat=? AND source_id=?', String(m.chat.id), m.message_id);
  let u: UserRow | null = privateChat ? await ensureUser(e, String(m.chat.id), m.from, row?.received_at ?? job.created_at) : row ? await user(e, row.user_id) : null;
  if (!u) return;
  if (!privateChat && !await admittedBindingMatches(e, job, m, u)) {
    if (row) await run(e, "UPDATE messages SET delivery='suppressed' WHERE id=? AND delivery='pending'", row.id);
    return;
  }
  if (privateChat && u.blocked) {
    if(row&&!edited&&!await reconcileBlockedInbound(e,row,waitUntil)&&row.delivery==='pending')await run(e,"UPDATE messages SET delivery='blocked' WHERE id=?",row.id);
    return;
  }
  if(privateChat&&!await privateAdmissionMatches(e,job,u)) {
    if(row&&!edited&&row.delivery==='pending')await run(e,"UPDATE messages SET delivery='suppressed' WHERE id=?",row.id);
    return;
  }
  if(privateChat) {
    // A quick ban/unblock cannot revive blocked backlog. Earlier issued sends
    // still need their mappings recovered, without permission to issue anew.
    if(row&&!edited&&row.delivery==='blocked'){await reconcileBlockedInbound(e,row,waitUntil);return;}
    // The durable marker outlives rule edits and unblocking while this job retries.
    if(await one(e,"SELECT id FROM jobs WHERE id=? AND json_extract(payload,'$.moderationBlocked')=1",job.id))return;
    // Albums make one decision across all collected captions immediately before
    // freezing their business batch. Edited captions remain separate decisions.
    if(edited||!m.media_group_id) {
      const checked=await one(e,"SELECT id FROM jobs WHERE id=? AND json_extract(payload,'$.moderationChecked')=1",job.id);
      const delivered=!!row&&(!edited&&row.delivery!=='pending'||await moderationDeliveryStarted(e,row,job,edited));
      if(!checked&&!delivered) {
        const rule=await matchBlockRules(e,m);
        if(rule) {
          await setBlocked(e,job,u.tgid,true,{source:'rule',rule,...(row?{messageId:row.id}:{})},waitUntil);
          u=(await user(e,u.tgid))!;
          // The independent notice lane creates a missing conversation and its card.
          if(u.thread_id)await scheduleCard(e,job,u,false,waitUntil);
          return;
        }
      }
      await sealModerationDecision(e,job);
    }
  }
  if (edited) {await edit(e, job, row, m, u,waitUntil); return;}
  if (!row || row.tombstone || row.deletion !== 'none') return;
  if (!privateChat && (!u.thread_id || u.thread_id !== m.message_thread_id || row.thread_id !== u.thread_id)) {
    await run(e, "UPDATE messages SET delivery='suppressed' WHERE id=? AND delivery='pending'", row.id);
    await notify(e, `old-thread:${row.id}`, m.message_thread_id ?? null, '此话题已不是当前绑定，消息未转发。请在当前有效用户话题发送。');
    return;
  }
  const command = m.text?.match(/^\/(start|help)(?:@[A-Za-z0-9_]+)?(?:\s|$)/)?.[1];
  if (privateChat && command) {await fixedReply(e, row, m, command,waitUntil); return;}
  if (m.text?.startsWith('/')) {await run(e, "UPDATE messages SET delivery='ignored',business=0 WHERE id=?", row.id); return;}
  if (!(m.text || m.photo || m.video || m.audio || m.voice || m.document || m.sticker || m.animation)) {
    await run(e, "UPDATE messages SET delivery='ignored',business=0 WHERE id=?", row.id);
    await audit(e, 'unsupported_message', {message: row.id},waitUntil);
    return;
  }
  if (privateChat) {
    // ensureUser just returned the current binding. The Bot's final guard
    // rejects a later binding change before any new external side effect.
    if (!u.thread_id) u = await ensureThread(e, job, u.tgid, false,waitUntil);
    if (!u.thread_id) {await audit(e, 'forward_missing_thread', {message: row.id},waitUntil); return;}
    if(!await ensureInitialCardReady(e,job,u))throw new RetryLater(now()+1000);
    await scheduleCard(e, job, u, false, waitUntil);
  }
  if (m.media_group_id) {
    row = await one<MessageRow>(e, 'SELECT * FROM messages WHERE id=?', row.id);
    if (!row || row.tombstone || row.deletion !== 'none') return;
    await album(e, job, row, m, u, waitUntil);
    if(privateChat)await initialLongCaption(e,row.id,m,u);
    return;
  }
  // copyOne rechecks the current row before preparing its request. Album
  // batches and terminal receipt recovery retain their own state reads.
  if (row.delivery === 'pending') await copyOne(e, row, m, u, undefined, waitUntil);
  else if (row.direction === 'out') {await syncReceipt(e, row.id, false, waitUntil);await restoreDeliveryNotice(e,row,waitUntil);}
  if(privateChat)await initialLongCaption(e,row.id,m,u);
}

async function recoverPrivateTarget(e: Env, row: MessageRow): Promise<void> {
  if (row.private_id || row.direction === 'in' || row.epoch!==e.RECOVERY_EPOCH) return;
  const {key,method,members:memberIds} = await latestDelivery(e,row);
  if (!await one(e, 'SELECT op_key FROM operations WHERE op_key=?', `${e.RECOVERY_EPOCH}:${key}`)) return;
  // The row is tombstoned before this call. Existing DO/D1 journal results can
  // be read, while the guard forbids issuing any new Telegram content request.
  const outcome = await call(e, key, method, {}, {messageIds: [row.id]});
  let id: number | null = null;
  if (outcome.status === 'success') {
    if (memberIds) {
      const results = Array.isArray(outcome.result) ? outcome.result.map(knownMessageId) : [];
      if (results.length === memberIds.length && results.every(x => x !== null) && new Set(results).size===memberIds.length) id = results[memberIds.indexOf(row.id)] ?? null;
    } else id = knownMessageId(outcome.result);
  }
  if (id !== null) {row.private_id = id; row.delivery = 'success'; await run(e, "UPDATE messages SET private_id=?,delivery='success' WHERE id=?", id, row.id);}
  else if (outcome.status === 'unknown' || outcome.status === 'success') {row.delivery = 'unknown'; await run(e, "UPDATE messages SET delivery='unknown' WHERE id=?", row.id);}
}

async function deleteRow(e:Env,row:MessageRow,opKey:string,guard?:IssueGuard,waitUntil?:WaitUntil):Promise<DeletionResult> {
  if(row.deletion==='deleted'||row.deletion==='unknown')return row.deletion;
  if(!validPrivateRow(e,row))return 'conflict';
  const operation=`${e.RECOVERY_EPOCH}:${opKey}`;
  // A different command/clear must not issue a second delete after an
  // interruption between recording the external effect and updating messages.
  if(row.deletion_op && row.deletion_op!==operation) {
    const previous=await one<{phase:string;result:string|null}>(e,"SELECT phase,result FROM operations WHERE op_key=? AND method='deleteMessage'",row.deletion_op);
    if(previous && previous.phase!=='failed' && previous.phase!=='prepared') {
      const journal=previous.phase==='issued'?await recoverIssuedDelete(e,row.deletion_op):null;
      if(journal?.status!=='failed') {
        const confirmed=journal?journal.status==='success'&&journal.result===true:previous.phase==='success'&&previous.result==='true';
        const saved=confirmed?'deleted':'unknown';
        await run(e,'UPDATE messages SET deletion=? WHERE id=? AND deletion_op=?',saved,row.id,row.deletion_op);
        return saved;
      }
    }
  }
  const claimed=await run(e,`UPDATE messages SET tombstone=1,deletion_op=? WHERE id=? AND user_id=? AND private_id IS ?
    AND deletion_op IS ? AND deletion NOT IN ('deleted','unknown')`,operation,row.id,row.user_id,row.private_id,row.deletion_op??null);
  if(!claimed.meta.changes)return 'cancelled';
  await recoverPrivateTarget(e,row);
  let result:DeletionResult;
  let code:number|undefined;
  if(!row.private_id) {
    result=row.delivery==='unknown'?'unknown':row.delivery==='success'?'conflict':'unavailable';
  } else if(!Number.isSafeInteger(row.private_id)||row.private_id<=0||
    await one(e,'SELECT id FROM messages WHERE user_id=? AND private_id=? AND id!=? LIMIT 1',row.user_id,row.private_id,row.id)) {
    result='conflict';
  } else {
    // Inbound originals belong to the private chat even if no admin copy
    // was delivered. Only a reply-based recall needs that reverse mapping.
    const mismatch=row.direction==='in'?null:await deliveryMappingError(e,row);
    if(mismatch)result=mismatch;
    else {
      const outcome=await call(e,opKey,'deleteMessage',{chat_id:row.user_id,message_id:row.private_id},{...guard,deletionRow:row.id});
      result=await deletionResult(e,row,outcome);
      if(outcome.status!=='success')code=outcome.code;
    }
  }
  // Never release the lock on cancellation. A parallel clear may already
  // have captured this row and an unissued request is not a confirmed delete.
  if(result!=='cancelled')await run(e,'UPDATE messages SET deletion=? WHERE id=? AND deletion_op=?',result,row.id,operation);
  if(result!=='deleted'&&result!=='unavailable')await audit(e,'deletion_exception',{message:row.id,result,code},waitUntil);
  return result;
}

export async function deleteSingle(e: Env, job: Job, m: TGMessage, u: UserRow,waitUntil?:WaitUntil): Promise<void> {
  if(!authorised(e,m))return;
  const feedback=(reason:string)=>deletionNotice(e,`sc:${job.id}:result`,m.message_thread_id??null,reason);
  const reply=m.reply_to_message;
  if(!u.thread_id||m.message_thread_id!==u.thread_id||!await admittedBindingMatches(e,job,m,u))
    return feedback('未删除：绑定已变化，请在当前有效用户话题重新确认。');
  if(m.external_reply || reply && (String(reply.chat.id)!==e.ADMIN_CHAT_ID ||
    reply.message_thread_id!==undefined && reply.message_thread_id!==u.thread_id))
    return feedback('未删除：引用不属于当前群组或话题，请直接回复本话题中的目标消息。');
  if(!reply||reply.forum_topic_created||reply.message_id===u.thread_id)
    return feedback('未删除：请先回复要撤回的那一条业务消息，再单独发送 /sc。');
  const matches=await all<MessageRow>(e,'SELECT * FROM messages WHERE admin_id=? LIMIT 2',reply.message_id);
  const row=matches[0];
  if(!row || row.user_id!==u.tgid || row.thread_id!==u.thread_id || row.business!==1 || !['in','out'].includes(row.direction))
    return feedback('未删除：当前话题没有这条消息的用户端映射。请回复原业务消息，不要回复资料卡、历史补充或命令。');
  if(matches.length!==1||!validPrivateRow(e,row))return feedback('未删除：消息映射冲突，已停止操作。');
  if(reply.media_group_id&&!row.media_group)return feedback('未删除：原相册映射不完整，无法安全确认目标。');
  if(await offerAlbumChoice(e,job,u,row,String(m.from!.id)))return;
  await recallMapped(e,job,u,row,waitUntil);
}

/** Called after a direct reply or a single authenticated album selection. */
export async function recallMapped(e:Env,job:Job,u:UserRow,row:MessageRow,waitUntil?:WaitUntil) {
  const feedback=(reason:string)=>deletionNotice(e,`sc:${job.id}:result`,u.thread_id,reason);
  if(!row.admin_id||!u.thread_id||row.user_id!==u.tgid||row.thread_id!==u.thread_id||row.business!==1||
     !['in','out'].includes(row.direction)||!validPrivateRow(e,row))return feedback('未删除：消息映射冲突，已停止操作。');
  if(row.direction==='in' && row.deletion!=='deleted' && row.deletion!=='unknown') {
    // Do not tombstone a different private original if album copy IDs were
    // swapped. A clear uses its own captured private IDs, not this reply.
    const mismatch=await deliveryMappingError(e,row);
    if(mismatch)return feedback(mismatch==='unknown'?'未删除：管理员副本投递结果未知，无法确认引用目标。':'未删除：管理员副本映射冲突，已停止操作。');
  }
  const key=`delete:${row.id}:${job.id}`;
  const repeated=row.deletion==='deleted'&&row.deletion_op!==`${e.RECOVERY_EPOCH}:${key}`;
  const result=await deleteRow(e,row,key,{deletionAdminId:row.admin_id,threadVersion:{userId:u.tgid,version:u.binding_version,threadId:u.thread_id}},waitUntil);
  if (!row.media_group) await syncReceipt(e,row.id,false,waitUntil);
  if(repeated)return feedback('这条私聊消息此前已确认删除，未重复操作。');
  if (row.media_group) await albumStatus(e, row, true, `delete:${job.id}`,waitUntil);
  if(result!=='deleted')await feedback((result==='unknown'?'删除':'未删除：')+deletionReasons[result]+'。');
}

/** Only an ingress-captured, tombstoned snapshot may be cleared. */
export async function clearConversation(e: Env, job: Job, u: UserRow, batchId?: string,waitUntil?:WaitUntil): Promise<void> {
  const started = now();
  if (!batchId) return;
  const batch = await one<{user_id: string; state: string}>(e, 'SELECT user_id,state FROM deletion_batches WHERE id=?', batchId);
  if (!batch || batch.user_id !== u.tgid || batch.state === 'done') return;
  const items = await all<{message_id: number}>(e, "SELECT message_id FROM deletion_items WHERE batch_id=? AND result='pending' ORDER BY message_id LIMIT ?", batchId, CLEAR_LIMIT);
  let processedThrough: number | undefined;
  for (const item of items) {
    const row = await one<MessageRow>(e, 'SELECT * FROM messages WHERE id=? AND user_id=?', item.message_id, u.tgid);
    const result = row?.tombstone ? await deleteRow(e, row, `clear:${batchId}:${row.id}`,undefined,waitUntil) : 'conflict';
    if (row?.admin_id && !row.media_group && row.tombstone) await syncReceipt(e, row.id,false,waitUntil);
    await run(e, 'UPDATE deletion_items SET result=? WHERE batch_id=? AND message_id=?', result, batchId, item.message_id);
    processedThrough = item.message_id;
    // Yield only after the external result and this item are durable. Never
    // interrupt an in-flight deletion or reuse the unprocessed selection tail.
    if (now() - started >= CLEAR_BUDGET_MS) break;
  }
  const pending = await one<{n: number}>(e, "SELECT COUNT(*) n FROM deletion_items WHERE batch_id=? AND result='pending'", batchId);
  if (pending?.n) {
    await enqueue(e, u.tgid, 'clear', {batchId}, `clear:${batchId}:after:${processedThrough ?? job.id}`);
    return;
  }
  // Recalculate all affected albums once the batch has a final result, including
  // albums that crossed the bounded continuation between jobs.
  const albumRows = await all<MessageRow>(e, 'SELECT m.* FROM messages m JOIN deletion_items d ON d.message_id=m.id WHERE d.batch_id=? AND m.user_id=? AND m.media_group IS NOT NULL GROUP BY m.source_chat,m.media_group', batchId,u.tgid);
  for (const row of albumRows) await albumStatus(e, row, true, `clear:${batchId}:${row.id}`,waitUntil);
  const counts = await all<{result: string; n: number}>(e, 'SELECT result,COUNT(*) n FROM deletion_items WHERE batch_id=? GROUP BY result', batchId);
  const count = (result: string) => counts.find(r => r.result === result)?.n ?? 0;
  const details=counts.filter(c=>!['deleted','unknown'].includes(c.result))
    .map(c=>`${deletionReasons[c.result as DeletionResult]??'未删除'} ${c.n}`).join('，');
  await deletionNotice(e, `clear:${batchId}:summary`, u.thread_id, `清空已处理：确认删除 ${count('deleted')}，结果未知 ${count('unknown')}${details?'，'+details:''}。确认后新消息不在本次范围内。旧系统未记录历史无法追溯，数量未知。管理员历史和话题保留。`);
  await run(e, "UPDATE deletion_batches SET state='done' WHERE id=?", batchId);
}

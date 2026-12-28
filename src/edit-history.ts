import type {Env,MessageRow,Params,TGMessage} from './types';
import {all,stmt} from './db';

interface Entity extends Params {type:string;offset:number;length:number}
interface Content {text:string;entities:Entity[]}
export interface HistoryPlan {
  display:Content;
  retired?:Content;
  archive?:Content;
  overflow?:Content;
}
const content=(m:TGMessage):Content=>({
  text:m.text??m.caption??'',
  entities:((m.text!==undefined?m.entities:m.caption_entities)??[]) as Entity[]
});
export const longCaptionHint='说明超过 1024 个字符，完整内容见下方回复。';
export function longCaption(m:TGMessage):Content|undefined {
  if(m.text===undefined&&m.caption&&Array.from(m.caption).length>1024)return content(m);
}
function mediaId(m:TGMessage) {
  const file=m.photo?.at(-1)??m.video??m.animation??m.document??m.audio??m.voice;
  return file?.file_unique_id||file?.file_id;
}
export function sameMedia(a:TGMessage,b:TGMessage) {
  return !!mediaId(a)&&mediaId(a)===mediaId(b);
}
function sameContent(a:Content,b:Content) {
  // Telegram can reorder nested entities or repeat the same range. Neither
  // the array order nor incidental sender metadata changes the rendering.
  const key=(e:Entity)=>JSON.stringify([
    e.type,e.offset,e.length,e.url,e.language,e.custom_emoji_id,(e.user as {id?:number}|undefined)?.id
  ]);
  const signature=(entities:Entity[])=>JSON.stringify([...new Set(entities.map(key))].sort());
  return a.text===b.text && signature(a.entities)===signature(b.entities);
}
const formatNames=new Map(Object.entries({
  bold:'粗体',italic:'斜体',underline:'下划线',strikethrough:'删除线',spoiler:'剧透',
  code:'行内代码',pre:'代码块',text_link:'文字链接',url:'网址',custom_emoji:'自定义表情',
  blockquote:'引用',expandable_blockquote:'折叠引用',text_mention:'提及',mention:'提及'
}));
interface RetiredLine {text:string;types:string}
function describeFormat(types:string) {
  const names=(JSON.parse(types) as string[]).map(t=>formatNames.get(t)??'其他格式');
  return [...new Set(names)].sort().join('、')||'纯文本';
}
const lengthOf=(text:string)=>Array.from(text).length;
/** Adjacent revisions can have exactly the same words but different styling.
 * Show the words once and keep the order of the formatting changes. Never
 * reactivate old links, mentions or custom emoji in an administrator copy. */
function struck(lines:RetiredLine[]):Content {
  const detailed:string[]=[],compact:string[]=[];
  for(let i=0;i<lines.length;) {
    const value=lines[i].text||'（无说明）';
    let end=i+1;
    while(end<lines.length && lines[end].text===lines[i].text)end++;
    if(end===i+1) {
      detailed.push(value);
      compact.push(value);
    } else {
      const formats=lines.slice(i,end).map(line=>describeFormat(line.types));
      detailed.push(value+'\n（格式变化 · '+formats.join(' → ')+'）');
      // No longer than the original repeated lines, even for a single glyph.
      compact.push(value+' '+formats.length+'版');
    }
    i=end;
  }
  const expanded=detailed.join('\n\n');
  const text=lengthOf(expanded)<=4096?expanded:compact.join('\n\n');
  return {text,entities:text?[{type:'strikethrough',offset:0,length:text.length}]:[]};
}

/** Telegram counts characters for the payload and UTF-16 units for entities.
 * Never truncate the current version or split an emoji, link or entity. The
 * previous inline page, including its then-current version, fits one text
 * message. On overflow archive that page once, as a reply in the same forum. */
export async function planHistory(e:Env,row:MessageRow,previous:TGMessage,m:TGMessage):Promise<HistoryPlan|null> {
  const before=content(previous),latest=content(m);
  const changed=!sameContent(before,latest);
  if(!changed&&mediaId(previous)===mediaId(m))return null;
  // Read only the names of saved entities. A long URL or a nested Telegram
  // user object need not be loaded for every earlier edit.
  const lines=await all<RetiredLine>(e,`SELECT previous_text AS text,
    (SELECT json_group_array(DISTINCT json_extract(value,'$.type')) FROM json_each(previous_entities) WHERE type='object') AS types
    FROM message_revisions WHERE message_id=? AND archive_status='inline' ORDER BY id`,row.id);
  if(changed)lines.push({text:before.text,types:JSON.stringify(before.entities.map(e=>e.type))});
  const plan:HistoryPlan={display:latest,...(changed?{retired:before}:{})};
  const overflow=longCaption(m);
  if(overflow) {
    // A client may submit more text than a bot can put on a caption.
    // Keep the media in place and use a protected, editable text reply.
    plan.display={text:longCaptionHint,entities:[]};
    if(changed)plan.overflow=overflow;
    if(lines.length)plan.archive=struck(lines);
    return plan;
  }
  if(!lines.length)return plan;
  const old=struck(lines);
  const limit=m.text!==undefined?4096:1024;
  const value=latest.text||'（说明已移除）';
  const label='编辑为：';
  let prefix=old.text+'\n\n'+label;
  // Bound the saved page too. Compaction must not allow an unbounded number
  // of same-text revisions to accumulate on the next read.
  const originalSize=lines.reduce((n,line)=>n+lengthOf(line.text||'（无说明）')+2,0);
  if(lengthOf(prefix+value)>limit || originalSize+lengthOf(label+value)>limit || latest.entities.length>=100) {
    plan.archive=old;
    prefix=Array.from(label+value).length<=limit?label:'';
  }
  plan.display={
    text:prefix+value,
    entities:[...(plan.archive?[]:old.entities),...latest.entities.map(entity=>({...entity,offset:entity.offset+prefix.length}))]
  };
  return plan;
}

/** Publish the new baseline and retire the old one together. A retry before
 * this commit reads the same input page and the same operation journals. */
export async function commitEdit(e:Env,row:MessageRow,m:TGMessage,updateId:number,plan?:HistoryPlan|null,archiveStatus?:string,overflowId?:number|null) {
  const statements=[stmt(e,`UPDATE messages SET version=?,payload=?,long_caption_id=?
    WHERE id=? AND version=? AND tombstone=0 AND deletion='none' AND delivery='success'`,
    updateId,JSON.stringify(m),plan?.retired?overflowId??null:row.long_caption_id??null,row.id,row.version)];
  if(plan?.retired)statements.push(stmt(e,`INSERT OR IGNORE INTO message_revisions(message_id,update_id,edited_at,previous_text,previous_entities)
    SELECT ?,?,?,?,? WHERE changes()=1`,row.id,updateId,m.edit_date??m.date,plan.retired.text,JSON.stringify(plan.retired.entities)));
  if(archiveStatus)statements.push(stmt(e,`UPDATE message_revisions SET archive_status=? WHERE message_id=? AND archive_status='inline'
    AND EXISTS(SELECT 1 FROM messages WHERE id=? AND version=?)`,archiveStatus,row.id,row.id,updateId));
  await e.DB.batch(statements);
}

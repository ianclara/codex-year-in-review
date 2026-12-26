#!/usr/bin/env node
'use strict';
// Codex Year in Review. Node 18+, no network or installed dependencies.
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const {ReadableStream} = require('node:stream/web');
const {createHash} = require('node:crypto');
const {createZstdDecompress} = require('node:zlib');
const YEAR = 2026;
const RATES = {"gpt-5.2": [1.75, 0.175, 14], "gpt-5.4": [2.5, 0.25, 15], "gpt-5.5": [5, 0.5, 30], "gpt-5.6-sol": [5, 0.5, 30], "gpt-5.6-terra": [2, 0.2, 12], "gpt-5.6-luna": [0.2, 0.02, 1.2], "gpt-6-sol": [2, 0.2, 10], "gpt-6-astra": [10, 1, 50], "gpt-6.1-terra": [1, 0.05, 5], "gpt-6.1-sol": [2, 0.1, 10], "gpt-6.2-sol": [2, 0.1, 10], "gpt-6.2-astra": [8, 0.4, 40], "gpt-6.3-astra": [8, 0.4, 40]};
const TEMPLATE_HASH = 'c32d76e03efd61131f7b944a9be60ef2524fa505c0942a61f39f38bfb86e64a3';

function template(){
  const file=path.join(__dirname,'index.html');
  if(!fs.lstatSync(file,{throwIfNoEntry:false})?.isFile())throw Error('TEMPLATE');
  const html=fs.readFileSync(file,'utf8').replace(/\r\n/g,'\n');
  if(createHash('sha256').update(html).digest('hex')!==TEMPLATE_HASH||
     !html.includes('\nconst data = {};\n')||html.includes('id="localLabels"'))throw Error('TEMPLATE');
  return html;
}

// Walk only the two Codex log subtrees. Do not follow links to other folders.
function logs(home){
  const files=[];
  function walk(dir,archived){
    for(const item of fs.readdirSync(dir,{withFileTypes:true})){
      if(item.isSymbolicLink())continue;
      const file=path.join(dir,item.name);
      if(item.isDirectory())walk(file,archived);
      else if(item.isFile()&&/^rollout-.*\.jsonl(?:\.zst)?$/.test(item.name))files.push({file,archived});
    }
  }
  for(const name of ['sessions','archived_sessions']){
    const dir=path.join(home,name);
    if(fs.lstatSync(dir,{throwIfNoEntry:false})?.isDirectory())walk(dir,name==='archived_sessions');
  }
  if(!files.length)throw Error('NO_FILES');
  return files.sort((a,b)=>Number(a.archived)-Number(b.archived)||path.basename(a.file).localeCompare(path.basename(b.file)));
}

// Read incrementally. Closing the iterator also closes an ignored or duplicate session.
let fallback;
async function* chunks(file){
  const compressed=file.endsWith('.zst');
  const source=fs.createReadStream(file,{
    flags:fs.constants.O_RDONLY|(fs.constants.O_NOFOLLOW||0),highWaterMark:65536
  });
  let decoder;
  try{
    if(!compressed){yield* source;return}
    if(createZstdDecompress){
      decoder=createZstdDecompress({chunkSize:262144});
      source.on('error',err=>decoder.destroy(err));
      yield* source.pipe(decoder);
      return;
    }
    fallback??=bundledZstd();
    let queue=[];
    const zstd=new fallback.Decompress(block=>{if(block.length)queue.push(block)});
    for await(const block of source){
      zstd.push(new Uint8Array(block.buffer,block.byteOffset,block.byteLength));
      yield* queue;
      queue=[];
    }
    zstd.push(new Uint8Array(0),true);
    yield* queue;
  }finally{source.destroy();decoder?.destroy()}
}

function openStream(file){
  const reader=chunks(file);
  return new ReadableStream({
    async pull(controller){
      const {value,done}=await reader.next();
      if(done)controller.close();else controller.enqueue(value);
    },
    cancel(){return reader.return()}
  });
}

function outputFolder(){
  for(let i=1;;i++){
    const dir='codex-year-in-review-'+YEAR+(i===1?'':'-'+i);
    try{fs.mkdirSync(dir,{mode:0o700});return dir}
    catch(error){if(error.code!=='EEXIST')throw error}
  }
}

function generate(html,{data,labels,skipped}){
  function inline(value){
    return JSON.stringify(value).replace(/</g,'\\u003c').replace(/\u2028/g,'\\u2028').replace(/\u2029/g,'\\u2029');
  }
  // Build the share from the blank template, then add local names only to the private copy.
  const stats=inline({...data,imported:true,skipped});
  const share=html.replace('\nconst data = {};\n',()=>'\nconst data = '+stats+';\n');
  const personal=share.replace('<body>',()=>'<body>\n<script type="application/json" id="localLabels">'+inline(labels)+'</script>');
  if(share===personal||share===html||share.includes('id="localLabels"'))throw Error('TEMPLATE');
  const dir=outputFolder();
  for(const [name,body] of [['share.html',share],['personal.html',personal]]){
    fs.writeFileSync(path.join(dir,name),body,{flag:'wx',mode:0o600});
  }
  console.log('个人版  '+dir+'/personal.html');
  console.log('分享版  '+dir+'/share.html');
  if(skipped)console.warn('有 '+skipped+' 份文件未能读取或解析，结果仅包含可用记录。');
}

async function main(){
  if(process.argv.length>2){
    console.log('用法  node generate.cjs\n读取本机 2026 年 Codex 会话及归档，在当前目录生成个人版和分享版。');
    if(!['--help','-h'].includes(process.argv[2]))process.exitCode=2;
    return;
  }
  if(Number(process.versions.node.split('.')[0])<18)throw Error('NODE');
  const html=template();
  const home=process.env.CODEX_HOME?path.resolve(process.env.CODEX_HOME):path.join(os.homedir(),'.codex');
  const files=logs(home);
  let last=Date.now();
  console.error('正在本机统计 '+files.length+' 份会话文件…');
  const result=await collectYear(files,YEAR,RATES,openStream,(count,total)=>{
    if(Date.now()-last>10000){console.error('已检查 '+count+' / '+total+' 份文件');last=Date.now()}
  });
  generate(html,result);
}

// Worker-local. Only aggregate numbers and a separate, local-only label list leave this function.
async function collectYear(files, year, rates, openStream, progress){
  const start=new Date(year,0,1).getTime(), end=new Date(year+1,0,1).getTime();
  const inYear=t=>Number.isFinite(t)&&start<=t&&t<end;
  const pad=n=>String(n).padStart(2,'0');
  const dateKey=d=>pad(d.getMonth()+1)+'.'+pad(d.getDate());
  const cents=x=>Math.round(x*100)/100;
  const positiveInt=n=>Number.isSafeInteger(n)&&n>=0;
  const knownModel=model=>typeof model==='string'&&Object.hasOwn(rates,model)?model:'其他模型';
  const sessions=new Set(), turns=new Map(), requests=new Set(), projects=new Map(), models=new Map();
  const decoder=new TextDecoder(), gapMinutes=10;
  let skipped=0, archived=0, missing=0, first=end, last=start;

  // Keep at most one bounded candidate line. Large tool results and images can
  // otherwise exceed a phone's memory before the first useful event arrives.
  async function readLines(stream, accept){
    const reader=stream.getReader(), cap=1024*1024, header=512;
    let buffer=new Uint8Array(1024), size=0, ignore=false, large=false;
    try{
      while(true){
        const {done,value}=await reader.read();
        if(done){
          if(size&&!ignore)accept(decoder.decode(buffer.subarray(0,size)),large);
          return
        }
        let offset=0;
        while(offset<value.length){
          const newline=value.indexOf(10,offset), stop=newline<0?value.length:newline;
          if(!ignore&&!large){
            const bytes=stop-offset;
            if(size<header&&size+bytes>=header){
              buffer.set(value.subarray(offset,offset+header-size),size);
              const prefix=decoder.decode(buffer.subarray(0,header));
              ignore=!/"type"\s*:\s*"(session_meta|turn_context|event_msg)"/.test(prefix)||
                (/"type"\s*:\s*"event_msg"/.test(prefix)&&
                  !/"type"\s*:\s*"(task_started|task_complete|turn_aborted|token_count|user_message|UserMessage|userMessage)"/.test(prefix));
            }
            if(!ignore){
              if(size+bytes>cap){large=true;size=header}
              else{
                if(size+bytes>buffer.length){
                  const next=new Uint8Array(Math.min(cap,Math.max(size+bytes,buffer.length*2)));
                  next.set(buffer.subarray(0,size));buffer=next;
                }
                buffer.set(value.subarray(offset,stop),size);
                size+=bytes
              }
            }
          }
          if(newline<0)break;
          if(size&&!ignore&&accept(decoder.decode(buffer.subarray(0,size)),large)===false)return;
          size=0;ignore=large=false;offset=newline+1
        }
      }
    }finally{
      try{await reader.cancel()}catch{}
      reader.releaseLock()
    }
  }

  function tokenVector(raw){
    if(!raw)return null;
    const {input_tokens:input,cached_input_tokens:hit=0,output_tokens:output,total_tokens:total}=raw;
    if(![input,hit,output].every(positiveInt)||hit>input||raw.cache_write_input_tokens||
      !positiveInt(input+output)||(total!=null&&total!==input+output))return null;
    return [input-hit,hit,output]
  }

  async function scan(file){
    let meta, current, previous='', model='其他模型', ignored=false;
    const items=new Map(), usage=[];
    function turn(id){
      if(!items.has(id))items.set(id,{id,events:[],legacy:[]});
      return items.get(id)
    }
    await readLines(await openStream(file),(line,large)=>{
      const type=/"type"\s*:\s*"(\w+)"/.exec(line)?.[1];
      if(!type)return;
      if(type!=='session_meta'&&type!=='turn_context'&&type!=='event_msg')return;
      let entry;
      if(large){
        // An image may be embedded after the item header. Do not buffer it.
        if(type!=='event_msg')return;
        const event=/"payload"\s*:\s*\{\s*"type"\s*:\s*"(\w+)"/.exec(line)?.[1];
        const item=/"item"\s*:\s*\{\s*"type"\s*:\s*"(\w+)"/.exec(line)?.[1];
        entry={timestamp:/"timestamp"\s*:\s*"([^"]+)"/.exec(line)?.[1],
          payload:{type:event,item:{type:item},turn_id:/"turn_id"\s*:\s*"([\w-]+)"/.exec(line)?.[1]}}
      }else{
        try{entry=JSON.parse(line)}catch{return}
      }
      const p=entry?.payload;
      if(!p||typeof p!=='object')return;
      const ts=Date.parse(entry.timestamp);
      if(type==='session_meta'){
        if(meta)return;
        const id=p.id||p.session_id, created=Date.parse(p.timestamp||entry.timestamp);
        if(!id||typeof id!=='string'||!Number.isFinite(created))return false;
        if(!inYear(created)||sessions.has(id)||(p.thread_source&&p.thread_source!=='user')||
            (p.source&& !['vscode','cli','exec','desktop'].includes(p.source))){
          ignored=true;return false
        }
        meta={id,created,cwd:typeof p.cwd==='string'?p.cwd:''};
        return
      }
      if(!meta||!inYear(ts))return;
      if(type==='turn_context'){
        model=knownModel(p.model);
        if(!meta.cwd&&typeof p.cwd==='string')meta.cwd=p.cwd;
        if(p.turn_id){
          if(current?.implicit){items.delete(current.id);current.id=p.turn_id;current.implicit=false;items.set(p.turn_id,current)}
          current=turn(p.turn_id);
        }
        return
      }
      if(p.type==='task_started'){
        current=turn(p.turn_id||meta.id+'#'+items.size);
        current.implicit=!p.turn_id;
        current.start=ts;
        return
      }
      if(p.type==='token_count'){
        const total=tokenVector(p.info?.total_token_usage), delta=tokenVector(p.info?.last_token_usage);
        if(!total||total.join()===previous)return;
        previous=total.join();
        if(!delta||!delta.some(Boolean))return;
        const key=(p.turn_id||current?.id||meta.id)+':'+previous;
        usage.push({key,model,delta});
        return
      }
      const item=p.type==='item_completed'&&['UserMessage','userMessage','user_message'].includes(p.item?.type);
      if(!item&&!['user_message','task_complete','turn_aborted'].includes(p.type))return;
      if(p.turn_id)current=turn(p.turn_id);
      if(!current&&p.type==='user_message')current=turn(meta.id+'#'+items.size);
      if(!current)return;
      if(item)current.events.push(inYear(p.completed_at_ms)?p.completed_at_ms:ts);
      if(p.type==='user_message')current.legacy.push(ts);
      // The desktop client also emits task_complete for failed turns.
      if(p.type==='task_complete'&&p.error==null&&(!p.status||p.status==='completed')){
        current.finish=inYear(p.completed_at*1000)?p.completed_at*1000:ts;
        current.duration=positiveInt(p.duration_ms)?p.duration_ms:
          current.start<=current.finish?current.finish-current.start:null;
      }
      if(p.type==='turn_aborted'||p.type==='task_complete')current=null
    });
    if(ignored)return;
    if(!meta){skipped++;return}
    // Newer clients emit item_completed. Some also write a legacy echo.
    const completed=[];
    for(const t of items.values()){
      const times=t.events.length?t.events:t.legacy;
      if(t.finish&&times.length)completed.push({id:t.id,times,finish:t.finish,duration:t.duration})
    }
    if(!completed.length)return;
    return {meta,completed,usage}
  }

  // Commit a file only once its stream has closed successfully. Session and
  // turn IDs stay in memory solely to deduplicate archived copies and forks.
  function merge(record,isArchive){
    const {meta:{id,cwd,created},completed,usage}=record;
    sessions.add(id);if(isArchive)archived++;
    first=Math.min(first,created);
    if(!projects.has(cwd))projects.set(cwd,{cwd,count:0,days:new Set(),times:[],tokens:null,cost:null});
    const project=projects.get(cwd);project.count++;
    for(const t of completed){
      const original=turns.get(t.id);
      if(!original||original.finish>t.finish)turns.set(t.id,{...t,project})
    }
    if(!usage.length)missing++;
    for(const {key,model,delta} of usage){
      if(requests.has(key))continue;
      requests.add(key);
      if(!models.has(model))models.set(model,[0,0,0]);
      const sum=models.get(model);
      delta.forEach((n,i)=>sum[i]+=n);
      project.tokens=(project.tokens??0)+delta[0]+delta[1]+delta[2];
      const prices=rates[model];
      if(prices)project.cost=(project.cost??0)+delta.reduce((a,v,i)=>a+v*prices[i]/1e6,0);
    }
  }
  for(const [i,{file,archived:isArchive}] of files.entries()){
    let record;
    try{record=await scan(file)}catch{skipped++}
    if(record)merge(record,isArchive);
    progress(i+1,files.length)
  }
  if(!turns.size)throw new Error('NO_RECORDS');

  const calendar={}, dailyProjects=new Map(), nights=new Set(), messages=[], intervals=[];
  const hours=Array(24).fill(0), monthly=Array(12).fill(0);
  let nightMessages=0;
  for(const {times,finish,duration,project} of turns.values()){
    const date=new Date(finish), day=dateKey(date);
    (calendar[day]??=[0,0,0])[1]++;
    hours[date.getHours()]++;monthly[date.getMonth()]++;
    last=Math.max(last,finish);
    if(duration!=null)intervals.push([Math.max(start,finish-duration),finish]);
    for(const ts of times){
      const d=new Date(ts), key=dateKey(d);
      first=Math.min(first,ts);last=Math.max(last,ts);
      messages.push(ts);project.times.push(ts);project.days.add(key);
      if(!dailyProjects.has(key))dailyProjects.set(key,new Set());
      dailyProjects.get(key).add(project);
      const row=calendar[key]??=[0,0,0];
      row[0]++;row[2]=dailyProjects.get(key).size;
      if(d.getHours()<5){nightMessages++;nights.add(key)}
    }
  }
  function chatMs(times){
    times.sort((a,b)=>a-b);
    let ms=null;
    for(let i=1;i<times.length;i++){
      const gap=times[i]-times[i-1];
      if(gap<=gapMinutes*60000)ms=(ms??0)+gap
    }
    return ms
  }
  let busyMs=null,right=start;
  for(const [from,to] of intervals.sort((a,b)=>a[0]-b[0])){
    busyMs=(busyMs??0)+Math.max(0,to-Math.max(from,right));right=Math.max(right,to)
  }
  const activeMs=chatMs(messages),dates=Object.keys(calendar).sort(), active=dates.filter(day=>calendar[day][1]);
  let streak=0,run=0,prior,streakFrom,streakTo;
  active.forEach((day,i)=>{
    const [m,d]=day.split('.').map(Number), stamp=Date.UTC(year,m-1,d);
    run=stamp-prior===86400000?run+1:1;prior=stamp;
    if(run>streak){streak=run;streakFrom=active[i-run+1];streakTo=day}
  });
  const totals=[0,0,0], money=[0,0,0], modelRows=[];
  let unpriced=0,priced=false;
  for(const [model,counts] of models){
    const price=rates[model]||null;
    const tokens=counts.reduce((a,b)=>a+b);
    counts.forEach((v,i)=>totals[i]+=v);
    let cost=null;
    if(price){
      priced=true;cost=0;
      counts.forEach((v,i)=>{const n=v*price[i]/1e6;cost+=n;money[i]+=n});
      cost=cents(cost)
    }else unpriced+=tokens;
    modelRows.push([model,tokens,cost,price,...counts])
  }
  const labels=[], rows=[],projectDays=[];
  for(const p of [...projects.values()].sort((a,b)=>b.count-a.count)){
    labels.push(p.cwd.split(/[\\/]/).filter(Boolean).pop()||'未记录');
    const ms=chatMs(p.times);
    rows.push([p.count,p.tokens,ms==null?null:Math.round(ms/6000)/10,p.cost==null?null:cents(p.cost)]);
    projectDays.push(p.days.size)
  }
  const from=new Date(first),to=new Date(last);
  const units=(ms,n)=>ms==null?null:Math.round(ms/n);
  const data={
    year,start:dateKey(from),end:dateKey(to)+' '+pad(to.getHours())+':'+pad(to.getMinutes()),
    sessions:sessions.size,archived,legacy:0,rounds:turns.size,messages:messages.length,
    projects:rows,projectDays,calendar:Object.fromEntries(dates.map(key=>[key,calendar[key]])),
    days:active.length,streak,streakFrom,streakTo,nightDays:nights.size,nightMessages,
    hours,firstMonth:from.getMonth()+1,months:monthly.slice(from.getMonth(),to.getMonth()+1),
    gapMinutes,activeHours:units(activeMs,3600000),activeMinutes:units(activeMs,60000),
    busy:units(busyMs,3600000),busyMinutes:units(busyMs,60000),
    models:modelRows.sort((a,b)=>b[1]-a[1]),missing,unpriced,
    tokens:models.size?totals.reduce((a,b)=>a+b):null,
    ordinary:models.size?totals[0]:null,cached:models.size?totals[1]:null,output:models.size?totals[2]:null,
    parts:priced?money.map(cents):null,dollars:priced?cents(money.reduce((a,b)=>a+b)):null
  };
  return {data,labels,skipped}
}


function bundledZstd(){
  // Local scope for the MIT-licensed UMD build, used on Node without native Zstd.
  const module={exports:{}},exports=module.exports;
  /* fzstd 0.1.1
MIT License

Copyright (c) 2020 Arjun Barrett

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
*/
!function(f){typeof module!='undefined'&&typeof exports=='object'?module.exports=f():typeof define!='undefined'&&define.amd?define(['fzstd',f]):(typeof self!='undefined'?self:this).fzstd=f()}(function(){var _e={};"use strict";var r=ArrayBuffer,t=Uint8Array,e=Uint16Array,n=Int16Array,a=Uint32Array,s=Int32Array,i=function(r,e,n){if(t.prototype.slice)return t.prototype.slice.call(r,e,n);(null==e||e<0)&&(e=0),(null==n||n>r.length)&&(n=r.length);var a=new t(n-e);return a.set(r.subarray(e,n)),a},o=function(r,e,n,a){if(t.prototype.fill)return t.prototype.fill.call(r,e,n,a);for((null==n||n<0)&&(n=0),(null==a||a>r.length)&&(a=r.length);n<a;++n)r[n]=e;return r},u=function(r,e,n,a){if(t.prototype.copyWithin)return t.prototype.copyWithin.call(r,e,n,a);for((null==n||n<0)&&(n=0),(null==a||a>r.length)&&(a=r.length);n<a;)r[e++]=r[n++]};_e.ZstdErrorCode={InvalidData:0,WindowSizeTooLarge:1,InvalidBlockType:2,FSEAccuracyTooHigh:3,DistanceTooFarBack:4,UnexpectedEOF:5};var h=["invalid zstd data","window size too large (>2046MB)","invalid block type","FSE accuracy too high","match distance too far back","unexpected EOF"],f=function(r,t,e){var n=Error(t||h[r]);if(n.code=r,Error.captureStackTrace&&Error.captureStackTrace(n,f),!e)throw n;return n},l=function(r,t,e){for(var n=0,a=0;n<e;++n)a|=r[t++]<<(n<<3);return a},v=function(r,t){return(r[t]|r[t+1]<<8|r[t+2]<<16|r[t+3]<<24)>>>0},c=function(r,e){var n=r[0]|r[1]<<8|r[2]<<16;if(3126568==n&&253==r[3]){var a=r[4],i=a>>5&1,o=a>>2&1,u=3&a,h=a>>6;8&a&&f(0);var c=6-i,b=3==u?4:u,y=l(r,c,b),p=h?1<<h:i,w=l(r,c+=b,p)+(1==h&&256),g=w;if(!i){var d=1<<10+(r[5]>>3);g=d+(d>>3)*(7&r[5])}g>2145386496&&f(1);var m=new t((1==e?w||g:e?0:g)+12);return m[0]=1,m[4]=4,m[8]=8,{b:c+p,y:0,l:0,d:y,w:e&&1!=e?e:m.subarray(12),e:g,o:new s(m.buffer,0,3),u:w,c:o,m:Math.min(131072,g)}}if(25481893==(n>>4|r[3]<<20))return v(r,4)+8;f(0)},b=function(r){for(var t=0;1<<t<=r;++t);return t-1},y=function(a,s,i){var o=4+(s<<3),u=5+(15&a[s]);u>i&&f(3);for(var h=1<<u,l=h,v=-1,c=-1,y=-1,p=h,w=new r(512+(h<<2)),g=new n(w,0,256),d=new e(w,0,256),m=new e(w,512,h),z=512+(h<<1),E=new t(w,z,h),k=new t(w,z+h);v<255&&l>0;){var A=b(l+1),T=o>>3,x=(1<<A+1)-1,F=(a[T]|a[T+1]<<8|a[T+2]<<16)>>(7&o)&x,S=(1<<A)-1,B=x-l-1,I=F&S;if(I<B?(o+=A,F=I):(o+=A+1,F>S&&(F-=B)),g[++v]=--F,-1==F?(l+=F,E[--p]=v):l-=F,!F)do{var U=o>>3;c=(a[U]|a[U+1]<<8)>>(7&o)&3,o+=2,v+=c}while(3==c)}(v>255||l)&&f(0);for(var D=0,M=(h>>1)+(h>>3)+3,W=h-1,O=0;O<=v;++O){var j=g[O];if(j<1)d[O]=-j;else for(y=0;y<j;++y){E[D]=O;do{D=D+M&W}while(D>=p)}}for(D&&f(0),y=0;y<h;++y){var C=d[E[y]]++,H=k[y]=u-b(C);m[y]=(C<<H)-h}return[o+7>>3,{b:u,s:E,n:k,t:m}]},p=function(r,n){var a=0,s=-1,i=new t(292),u=r[n],h=i.subarray(0,256),l=i.subarray(256,268),v=new e(i.buffer,268);if(u<128){var c=y(r,n+1,6),p=c[1],w=c[0]<<3,g=r[n+=u];g||f(0);for(var d=0,m=0,z=p.b,E=z,k=(++n<<3)-8+b(g);!((k-=z)<w);){var A=k>>3;if(h[++s]=p.s[d+=(r[A]|r[A+1]<<8)>>(7&k)&(1<<z)-1],(k-=E)<w)break;h[++s]=p.s[m+=(r[A=k>>3]|r[A+1]<<8)>>(7&k)&(1<<E)-1],z=p.n[d],d=p.t[d],E=p.n[m],m=p.t[m]}++s>255&&f(0)}else{for(s=u-127;a<s;a+=2){var T=r[++n];h[a]=T>>4,h[a+1]=15&T}++n}var x=0;for(a=0;a<s;++a)(I=h[a])>11&&f(0),x+=I&&1<<I-1;var F=b(x)+1,S=1<<F,B=S-x;for(B&B-1&&f(0),h[s++]=b(B)+1,a=0;a<s;++a){var I;++l[h[a]=(I=h[a])&&F+1-I]}var U=new t(S<<1),D=U.subarray(0,S),M=U.subarray(S);for(v[F]=0,a=F;a>0;--a){var W=v[a];o(M,a,W,v[a-1]=W+l[a]*(1<<F-a))}for(v[0]!=S&&f(0),a=0;a<s;++a){var O=h[a];if(O){var j=v[O];o(D,a,j,v[O]=j+(1<<F-O))}}return[n,{n:M,b:F,s:D}]},w=y(new t([81,16,99,140,49,198,24,99,12,33,196,24,99,102,102,134,70,146,4]),0,6)[1],g=y(new t([33,20,196,24,99,140,33,132,16,66,8,33,132,16,66,8,33,68,68,68,68,68,68,68,68,36,9]),0,6)[1],d=y(new t([32,132,16,66,102,70,68,68,68,68,36,73,2]),0,5)[1],m=function(r,t){for(var e=r.length,n=new s(e),a=0;a<e;++a)n[a]=t,t+=1<<r[a];return n},z=new t(new s([0,0,0,0,16843009,50528770,134678020,202050057,269422093]).buffer,0,36),E=m(z,0),k=new t(new s([0,0,0,0,0,0,0,0,16843009,50528770,117769220,185207048,252579084,16]).buffer,0,53),A=m(k,3),T=function(r,t,e){var n=r.length,a=t.length,s=r[n-1],i=(1<<e.b)-1,o=-e.b;s||f(0);for(var u=0,h=e.b,l=(n<<3)-8+b(s)-h,v=-1;l>o&&v<a;){var c=l>>3;t[++v]=e.s[u=(u<<h|(r[c]|r[c+1]<<8|r[c+2]<<16)>>(7&l))&i],l-=h=e.n[u]}l==o&&v+1==a||f(0)},x=function(r,t,e){var n=6,a=t.length+3>>2,s=a<<1,i=a+s;T(r.subarray(n,n+=r[0]|r[1]<<8),t.subarray(0,a),e),T(r.subarray(n,n+=r[2]|r[3]<<8),t.subarray(a,s),e),T(r.subarray(n,n+=r[4]|r[5]<<8),t.subarray(s,i),e),T(r.subarray(n),t.subarray(i),e)},F=function(r,n,a){var s,u=n.b,h=r[u],l=h>>1&3;n.l=1&h;var v=h>>3|r[u+1]<<5|r[u+2]<<13,c=(u+=3)+v;if(1==l){if(u>=r.length)return;return n.b=u+1,a?(o(a,r[u],n.y,n.y+=v),a):o(new t(v),r[u])}if(!(c>r.length)){if(0==l)return n.b=c,a?(a.set(r.subarray(u,c),n.y),n.y+=v,a):i(r,u,c);if(2==l){var m=r[u],F=3&m,S=m>>2&3,B=m>>4,I=0,U=0;F<2?1&S?B|=r[++u]<<4|(2&S&&r[++u]<<12):B=m>>3:(U=S,S<2?(B|=(63&r[++u])<<4,I=r[u]>>6|r[++u]<<2):2==S?(B|=r[++u]<<4|(3&r[++u])<<12,I=r[u]>>2|r[++u]<<6):(B|=r[++u]<<4|(63&r[++u])<<12,I=r[u]>>6|r[++u]<<2|r[++u]<<10)),++u;var D=a?a.subarray(n.y,n.y+n.m):new t(n.m),M=D.length-B;if(0==F)D.set(r.subarray(u,u+=B),M);else if(1==F)o(D,r[u++],M);else{var W=n.h;if(2==F){var O=p(r,u);I+=u-(u=O[0]),n.h=W=O[1]}else W||f(0);(U?x:T)(r.subarray(u,u+=I),D.subarray(M),W)}var j=r[u++];if(j){255==j?j=32512+(r[u++]|r[u++]<<8):j>127&&(j=j-128<<8|r[u++]);var C=r[u++];3&C&&f(0);for(var H=[g,d,w],L=2;L>-1;--L){var Z=C>>2+(L<<1)&3;if(1==Z){var q=new t([0,0,r[u++]]);H[L]={s:q.subarray(2,3),n:q.subarray(0,1),t:new e(q.buffer,0,1),b:0}}else 2==Z?(u=(s=y(r,u,9-(1&L)))[0],H[L]=s[1]):3==Z&&(n.t||f(0),H[L]=n.t[L])}var G=n.t=H,J=G[0],K=G[1],N=G[2],P=r[c-1];P||f(0);var Q=(c<<3)-8+b(P)-N.b,R=Q>>3,V=0,X=(r[R]|r[R+1]<<8)>>(7&Q)&(1<<N.b)-1,Y=(r[R=(Q-=K.b)>>3]|r[R+1]<<8)>>(7&Q)&(1<<K.b)-1,$=(r[R=(Q-=J.b)>>3]|r[R+1]<<8)>>(7&Q)&(1<<J.b)-1;for(++j;--j;){var _=N.s[X],rr=N.n[X],tr=J.s[$],er=J.n[$],nr=K.s[Y],ar=K.n[Y],sr=1<<nr,ir=sr+((r[R=(Q-=nr)>>3]|r[R+1]<<8|r[R+2]<<16|r[R+3]<<24)>>>(7&Q)&sr-1);R=(Q-=k[tr])>>3;var or=A[tr]+((r[R]|r[R+1]<<8|r[R+2]<<16)>>(7&Q)&(1<<k[tr])-1);R=(Q-=z[_])>>3;var ur=E[_]+((r[R]|r[R+1]<<8|r[R+2]<<16)>>(7&Q)&(1<<z[_])-1);if(R=(Q-=rr)>>3,X=N.t[X]+((r[R]|r[R+1]<<8)>>(7&Q)&(1<<rr)-1),R=(Q-=er)>>3,$=J.t[$]+((r[R]|r[R+1]<<8)>>(7&Q)&(1<<er)-1),R=(Q-=ar)>>3,Y=K.t[Y]+((r[R]|r[R+1]<<8)>>(7&Q)&(1<<ar)-1),ir>3)n.o[2]=n.o[1],n.o[1]=n.o[0],n.o[0]=ir-=3;else{var hr=ir-(0!=ur);hr?(ir=3==hr?n.o[0]-1:n.o[hr],hr>1&&(n.o[2]=n.o[1]),n.o[1]=n.o[0],n.o[0]=ir):ir=n.o[0]}for(L=0;L<ur;++L)D[V+L]=D[M+L];M+=ur;var fr=(V+=ur)-ir;if(fr<0){var lr=-fr,vr=n.e+fr;for(lr>or&&(lr=or),L=0;L<lr;++L)D[V+L]=n.w[vr+L];V+=lr,or-=lr,fr=0}for(L=0;L<or;++L)D[V+L]=D[fr+L];V+=or}if(V!=M)for(;M<D.length;)D[V++]=D[M++];else V=D.length;a?n.y+=V:D=i(D,0,V)}else if(a){if(n.y+=B,M)for(L=0;L<B;++L)D[L]=D[M+L]}else M&&(D=i(D,M));return n.b=c,D}f(2)}},S=function(r,e){if(1==r.length)return r[0];for(var n=new t(e),a=0,s=0;a<r.length;++a){var i=r[a];n.set(i,s),s+=i.length}return n};function B(r,t){for(var e=[],n=+!t,a=0,s=0;r.length;){var i=c(r,n||t);if("object"==typeof i){for(n?(t=null,i.w.length==i.u&&(e.push(t=i.w),s+=i.u)):(e.push(t),i.e=0);!i.l;){var o=F(r,i,t);o||f(5),t?i.e=i.y:(e.push(o),s+=o.length,u(i.w,0,o.length),i.w.set(o,i.w.length-o.length))}a=i.b+4*i.c}else a=i;r=r.subarray(a)}return S(e,s)}_e.decompress=B;var I=function(){function r(r){this.ondata=r,this.c=[],this.l=0,this.z=0}return r.prototype.push=function(r,e){if("number"==typeof this.s){var n=Math.min(r.length,this.s);r=r.subarray(n),this.s-=n}var a=r.length+this.l;if(!this.s){if(e){if(!a)return void this.ondata(new t(0),!0);a<5&&f(5)}else if(a<18)return this.c.push(r),void(this.l=a);if(this.l&&(this.c.push(r),r=S(this.c,a),this.c=[],this.l=0),"number"==typeof(this.s=c(r)))return this.push(r,e)}if("number"!=typeof this.s){if(a<(this.z||3))return e&&f(5),this.c.push(r),void(this.l=a);if(this.l&&(this.c.push(r),r=S(this.c,a),this.c=[],this.l=0),!this.z&&a<(this.z=2&r[this.s.b]?4:3+(r[this.s.b]>>3|r[this.s.b+1]<<5|r[this.s.b+2]<<13)))return e&&f(5),this.c.push(r),void(this.l=a);for(this.z=0;;){var s=F(r,this.s);if(!s){e&&f(5);var i=r.subarray(this.s.b);return this.s.b=0,this.c.push(i),void(this.l+=i.length)}if(this.ondata(s,!1),u(this.s.w,0,s.length),this.s.w.set(s,this.s.w.length-s.length),this.s.l){var o=r.subarray(this.s.b);return this.s=4*this.s.c,void this.push(o,e)}}}else e&&f(5)},r}();_e.Decompress=I;return _e});
  return module.exports;
}

main().catch(error=>{
  const messages={
    NODE:'请使用 Node.js 18 或以上版本。',
    TEMPLATE:'请将同一版本的空白 index.html 和 generate.cjs 放在一起运行。',
    NO_FILES:'未在当前电脑的 Codex 会话和归档目录中找到日志。请确认在使用过 Codex 的本机运行，并检查 CODEX_HOME。',
    NO_RECORDS:'未读到可统计的 2026 年已完成对话。请检查本机记录和读取权限。'
  };
  const denied=['EACCES','EPERM'].includes(error.code);
  console.error(messages[error.message]||(denied?'权限不足，请检查会话目录读取权限和输出目录写入权限。':'生成失败，请检查本地文件与剩余空间。'));
  process.exitCode=1;
});

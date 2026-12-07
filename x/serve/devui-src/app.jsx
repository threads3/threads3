import {render} from 'preact';
import {useEffect,useMemo,useState} from 'preact/hooks';

const apiBase='/v1/dev';
const views=['tree','timeline','context','model-io','usage','approvals','compare','workflow','extensions'];
const labels={tree:'Tree',timeline:'Timeline',context:'Context','model-io':'Model I/O',usage:'Usage',approvals:'Approvals',compare:'Compare',workflow:'Workflow',extensions:'Extensions'};
function esc(s){return encodeURIComponent(s)}
function fmtTime(s){if(!s)return '';try{return new Date(s).toLocaleString()}catch{return s}}
function num(n){return n==null?'0':Number(n).toLocaleString()}
function jsonText(v){return JSON.stringify(v,null,2)}

function useToken(){
 const [token,setTokenState]=useState(()=>localStorage.getItem('threads3-dev-token')||'');
 const setToken=v=>{setTokenState(v);if(v)localStorage.setItem('threads3-dev-token',v);else localStorage.removeItem('threads3-dev-token')};
 return [token,setToken];
}
function loopbackHost(){
 const h=location.hostname;
 return h==='localhost'||h==='::1'||h==='[::1]'||/^127\./.test(h);
}
async function api(path,token,options={}){
 const headers={};
 if(token){
  if(location.protocol==='http:'&&!loopbackHost())throw new Error('refusing to send a bearer token over non-loopback plain HTTP');
  headers.Authorization='Bearer '+token;
 }
 let body;
 if(options.body!==undefined){body=JSON.stringify(options.body);headers['Content-Type']='application/json'}
 const r=await fetch(apiBase+path,{method:options.method||'GET',headers,body});
 if(!r.ok){let msg=r.status+' '+r.statusText;try{msg=(await r.json()).error||msg}catch{}throw new Error(msg)}
 return r.json();
}
function Field({name,value}){return <div class="row"><span class="muted small">{name}</span><span>{value}</span></div>}
function Json({value}){return <pre class="json">{jsonText(value)}</pre>}
function Err({error}){return error?<div class="errbox">{String(error)}</div>:null}

function textContent(m){return (m.content||[]).filter(b=>b.type==='text').map(b=>b.text||'').join('\n').trim()}
function captureCase(entries,throughID,thread){
 if(!entries.find(e=>e.id===throughID&&e.active))throw new Error('select an entry on the active branch');
 const upto=[];for(const e of entries){if(e.active)upto.push(e);if(e.id===throughID)break}
 const msgs=upto.filter(e=>e.type==='message'&&e.data&&e.data.role).map(e=>({entry:e.id,...e.data}));
 let user=-1;for(let i=msgs.length-1;i>=0;i--)if(msgs[i].role==='user'&&textContent(msgs[i])){user=i;break}
 if(user<0)throw new Error('no user text message before this entry');
 let answer=-1;for(let i=msgs.length-1;i>user;i--)if(msgs[i].role==='assistant'&&textContent(msgs[i])){answer=i;break}
 if(answer<0)throw new Error('no assistant answer after that user input');
 const tools=[];for(const m of msgs.slice(user+1,answer+1))if(m.role==='assistant')for(const b of m.content||[])if(b.type==='tool_use')tools.push(b.name||b.tool_name||'');
 return {id:thread+'-'+throughID,input:textContent(msgs[user]),expected:{text:textContent(msgs[answer]),tools},tags:['captured']};
}
function downloadDatasetCase(entries,throughID,thread){
 const c=captureCase(entries,throughID,thread);
 const blob=new Blob([JSON.stringify(c)+'\n'],{type:'application/jsonl'});
 const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download='threads3-case.jsonl';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000);
}
function Tree({data,token,thread,openThread}){
 const [selected,setSelected]=useState(null);
 const [forkID,setForkID]=useState('');
 const [forkMsg,setForkMsg]=useState('');
 const entries=data?.entries||[];
 const byId=useMemo(()=>new Map(entries.map(e=>[e.id,e])),[entries]);
 const childCount=useMemo(()=>{const m=new Map();for(const e of entries)m.set(e.parent,(m.get(e.parent)||0)+1);return m},[entries]);
 const depth=e=>{let d=0,seen=new Set();let p=e?.parent;while(p&&byId.has(p)&&!seen.has(p)){seen.add(p);if((childCount.get(p)||0)>1)d++;p=byId.get(p).parent}return Math.min(d,10)};
 const sel=entries.find(e=>e.id===selected);
 return <div class="split"><div class="card"><h3>Entries <span class="muted small">{entries.length}{data?.truncated?' of '+data.total:''}</span></h3>
  <ul class="tree">{entries.map(e=><li key={e.id} class={(e.active?'active ':'')+(selected===e.id?'selected':'')} style={{paddingLeft:(depth(e)*14+4)+'px'}} onClick={()=>setSelected(e.id)}>
   <span class="key">{e.seq}</span> <strong>{e.type}</strong> <span class="muted small">{e.id.slice(0,8)}</span>{e.active&&<span class="pill active">active</span>}
  </li>)}</ul></div>
 <div class="card"><h3>Entry detail</h3>{sel?<><Field name="id" value={sel.id}/><Field name="type" value={sel.type}/><Field name="time" value={fmtTime(sel.time)}/><Json value={sel.data??sel}/><div class="bar"><button onClick={()=>{try{downloadDatasetCase(entries,sel.id,thread);setForkMsg('dataset case downloaded; review it before committing')}catch(e){setForkMsg(e.message)}}}>加入数据集</button></div>{['step','await','effect','reconcile'].includes(sel.type)&&<div class="bar"><input placeholder="new thread id (optional)" value={forkID} onInput={e=>setForkID(e.currentTarget.value)}/><button disabled={!data?.write} onClick={async()=>{try{const r=await api('/threads/'+esc(thread)+'/fork',token,{method:'POST',body:{at:sel.id,id:forkID}});setForkMsg('forked as '+r.id)}catch(e){setForkMsg(e.message)}}}>Fork here</button></div>}{forkMsg&&<div class="small muted">{forkMsg}{forkMsg.startsWith('forked as ')&&<button onClick={()=>openThread(forkMsg.slice(10))}>Open</button>}</div>}</>:<div class="empty">Select an entry.</div>}</div></div>
}
function Timeline({data}){
 const items=data?.items||[];
 return <div class="card"><h3>Timeline</h3><table><thead><tr><th>seq</th><th>kind</th><th>key</th><th>status</th><th>start</th><th>duration</th><th>error</th></tr></thead><tbody>
 {items.map(x=><tr key={x.entry+x.key}><td class="key">{x.seq}</td><td>{x.kind}</td><td class="key">{x.key}</td><td class={x.status}>{x.status}</td><td>{fmtTime(x.started_at)}</td><td>{x.duration_ms?x.duration_ms+' ms':'—'}</td><td class="error">{x.error}</td></tr>)}
 </tbody></table></div>
}
function ContextView({data}){
 if(!data)return null;
 const t=data.tokens||{};
 return <div class="cards"><div class="usagegrid">
  <div class="card"><div class="muted small">total</div><div class="num">{num(t.total)}</div></div>
  <div class="card"><div class="muted small">system</div><div class="num">{num(t.system)}</div></div>
  <div class="card"><div class="muted small">tools</div><div class="num">{num(t.tools)}</div></div>
  <div class="card"><div class="muted small">messages</div><div class="num">{num(t.messages)}</div></div>
 </div>{data.context_plan&&<div class="card"><h3>Latest context plan</h3><div class="muted small">{data.context_plan.total_tokens} tokens · limit {data.context_plan.input_limit} · model {data.context_plan.model?.provider}:{data.context_plan.model?.id}</div><h3>Transform trace</h3><table><thead><tr><th>transform</th><th>action</th><th>section</th><th>before</th><th>after</th><th>detail</th></tr></thead><tbody>{(data.context_plan.trace||[]).map(x=><tr><td class="key">{x.transform}</td><td>{x.action}</td><td>{x.section||'—'}</td><td>{num(x.tokens_before)}</td><td>{num(x.tokens_after)}</td><td>{x.detail||''}</td></tr>)}</tbody></table><h3>Planned sections</h3>{(data.context_plan.sections||[]).map(x=><details><summary>{x.name} <span class="muted">{num(x.tokens)} tokens{x.sticky?' · sticky':''} · priority {x.priority}</span></summary><div class="muted small">content omitted; the log stores the conversation once</div></details>)}</div>}<div class="card"><h3>System sections</h3>{(data.system_sections||[]).map(x=><details><summary>{x.name} <span class="muted">{num(x.tokens)} tokens</span></summary><pre>{x.text}</pre></details>)}</div>
 <div class="card"><h3>Tools</h3>{(data.tools||[]).map(x=><details><summary>{x.name} <span class="muted">{num(x.tokens)} tokens</span></summary><p>{x.description}</p><Json value={x.input_schema}/></details>)}</div>
 <div class="card"><h3>Messages</h3>{(data.messages||[]).map((x,i)=><details><summary>#{i+1} {x.message?.role} <span class="muted">{num(x.tokens)} tokens</span></summary><div class="muted small">source {x.source_entry||'—'}</div><Json value={x.message}/></details>)}</div></div>
}
function ModelIO({data,onPage}){
 const [selected,setSelected]=useState(null);
 const xs=data?.exchanges||[];const sel=xs.find(x=>x.entry===selected);
 const offset=data?.offset||0,limit=data?.limit||50,total=data?.total||0;
 return <div class="split"><div class="card"><h3>Exchanges</h3><div class="bar"><button disabled={offset===0} onClick={()=>onPage(Math.max(0,offset-limit))}>Older</button><button disabled={offset+limit>=total} onClick={()=>onPage(offset+limit)}>Newer</button><span class="muted small">{offset+1}–{Math.min(offset+limit,total)} of {total}</span></div><ul class="tree">{xs.map(x=><li class={selected===x.entry?'selected':''} onClick={()=>setSelected(x.entry)}><span class="key">{x.seq}</span> {fmtTime(x.time)}</li>)}</ul></div>
 <div class="card"><h3>Exchange</h3>{sel?<><h3>Request</h3><Json value={sel.request}/><h3>Response</h3><Json value={sel.response}/></>:<div class="empty">Select an exchange.</div>}</div></div>
}
function Approvals({data,token,thread,reload}){
 const [custom,setCustom]=useState({});
 const [err,setErr]=useState('');
 async function answer(key,value){
  try{setErr('');await api('/threads/'+esc(thread)+'/resume',token,{method:'POST',body:{answers:{[key]:value}}});reload()}catch(e){setErr(e.message)}
 }
 const rows=data?.pending||[];
 return <div class="cards"><Err error={err}/><div class="card"><h3>Pending approvals and waits</h3><div class="muted small">status {data?.status||'—'} · writes {data?.write?'enabled':'disabled'}</div>{rows.length===0&&<div class="empty">No pending approvals.</div>}{rows.map(p=><div class="card" key={p.key}><div class="key">{p.key}</div><Json value={p.prompt||p.effect||p}/>{p.unknown?<div class="muted small">Outcome-unknown effect: reconcile it through the native API after checking the external system.</div>:<div class="bar"><button disabled={!data?.write} onClick={()=>answer(p.key,p.prompt&&Array.isArray(p.prompt.allowed)?{type:'approve'}:true)}>Approve</button><button disabled={!data?.write} onClick={()=>answer(p.key,p.prompt&&Array.isArray(p.prompt.allowed)?{type:'reject'}:false)}>Reject</button><input placeholder='custom JSON answer' value={custom[p.key]||''} onInput={e=>setCustom({...custom,[p.key]:e.currentTarget.value})}/><button disabled={!data?.write} onClick={()=>{try{answer(p.key,JSON.parse(custom[p.key]||'null'))}catch(e){setErr('invalid custom JSON: '+e.message)}}}>Send</button></div>}</div>)}</div></div>
}
function Compare({data,token,thread}){
 const [a,setA]=useState('');const [b,setB]=useState('');const [out,setOut]=useState(null);const [err,setErr]=useState('');
 async function run(){try{setErr('');setOut(await api('/threads/'+esc(thread)+'/compare?a='+esc(a)+'&b='+esc(b),token))}catch(e){setErr(e.message)}}
 return <div class="cards"><Err error={err}/><div class="card"><h3>Compare branches</h3><div class="bar"><input placeholder="entry A" value={a} onInput={e=>setA(e.currentTarget.value)}/><input placeholder="entry B" value={b} onInput={e=>setB(e.currentTarget.value)}/><button disabled={!a||!b} onClick={run}>Compare</button></div>{out&&<div class="usagegrid"><div class="card"><div class="muted small">common prefix</div><div class="num">{out.common}</div></div><div class="card"><div class="muted small">A-only</div><div class="num">{(out.a_only||[]).length}</div></div><div class="card"><div class="muted small">B-only</div><div class="num">{(out.b_only||[]).length}</div></div></div>}</div>{out&&<div class="split"><div class="card"><h3>A-only</h3><Json value={out.a_only}/></div><div class="card"><h3>B-only</h3><Json value={out.b_only}/></div></div>}</div>
}
function Workflow({data}){
 const nodes=data?.nodes||[];
 return <div class="card"><h3>Workflow execution</h3><div class="muted small">{data?.inferred?'Inferred from durable operations in this branch; declarative graph topology is not available to the dev server.':''}</div>{nodes.map((n,i)=><div class="card" key={n.id+i}><div class="row"><span class="pill">{n.kind}</span><span class="key">{n.key}</span><span class="muted small">{fmtTime(n.time)}</span></div>{n.error&&<div class="error small">{n.error}</div>}{i+1<nodes.length&&<div class="muted">↓</div>}</div>)}</div>
}
function Extensions({data}){
 const rows=data?.observed_types||[];const snap=data?.snapshot||{};
 return <><div class="card"><h3>Extension registry</h3>{data?.registry_available?<><Field name="version" value={snap.version}/><Field name="loaded" value={(snap.loaded||[]).join(', ')||'(none)'}/><h3>Event catalog</h3><table><thead><tr><th>event</th><th>domain</th><th>owner</th><th>interceptable</th></tr></thead><tbody>{(snap.events||[]).map(e=><tr key={e.name}><td class="key">{e.name}</td><td>{e.domain}</td><td>{e.owner}</td><td>{e.interceptable?'yes':'no'}</td></tr>)}</tbody></table><h3>Subscriptions</h3><table><thead><tr><th>event</th><th>owner</th><th>order</th></tr></thead><tbody>{(snap.subscriptions||[]).map((x,i)=><tr key={x.event+i}><td class="key">{x.event}</td><td>{x.owner}</td><td>{x.order}</td></tr>)}</tbody></table>{(snap.profile||[]).length>0&&<><h3>Profile rows</h3><Json value={snap.profile}/></>}</>:<div class="muted small">The server does not expose an extension registry snapshot; observed log entry types are shown instead.</div>}</div><div class="card"><h3>Observed entry types</h3><table><thead><tr><th>entry type</th><th>count</th><th>first</th><th>last</th></tr></thead><tbody>{rows.map(x=><tr key={x.type}><td class="key">{x.type}</td><td>{x.count}</td><td>{fmtTime(x.first)}</td><td>{fmtTime(x.last)}</td></tr>)}</tbody></table></div></>
}
function Usage({data}){
 if(!data)return null;const models=Object.entries(data.models||{});
 return <div class="cards"><div class="usagegrid"><div class="card"><div class="muted small">input tokens</div><div class="num">{num(data.total?.input_tokens)}</div></div><div class="card"><div class="muted small">output tokens</div><div class="num">{num(data.total?.output_tokens)}</div></div><div class="card"><div class="muted small">unknown calls</div><div class="num">{num(data.unknown_calls)}</div></div><div class="card"><div class="muted small">cache hit rate</div><div class="num">{((data.cache_hit_rate||0)*100).toFixed(1)}%</div><div class="muted small">{num(data.total?.cache_read_tokens)} / {num(data.total_input_tokens)}</div></div><div class="card"><div class="muted small">catalog cost</div><div class="num">{data.cost?`$${Number(data.cost.usd||0).toFixed(6)}`:"n/a"}</div>{data.cost&&!data.cost.complete&&<div class="muted small">partial</div>}</div></div>
 <div class="card"><h3>By model</h3><table><thead><tr><th>model</th><th>input</th><th>output</th><th>known</th></tr></thead><tbody>{models.map(([m,u])=><tr><td>{m}</td><td>{num(u.input_tokens)}</td><td>{num(u.output_tokens)}</td><td>{String(u.known)}</td></tr>)}</tbody></table></div></div>
}
function App(){
 const [token,setToken]=useToken();
 const [threads,setThreads]=useState([]);
 const [thread,setThread]=useState('');
 const [view,setView]=useState('tree');
 const [data,setData]=useState(null);
 const [filter,setFilter]=useState('');
 const [status,setStatus]=useState('');
 const [error,setError]=useState('');
 const [loading,setLoading]=useState(false);
 const [ioOffset,setIoOffset]=useState(null);
 const [auto,setAuto]=useState(false);
 async function loadThreads(){try{setError('');const q=new URLSearchParams();if(status)q.set('status',status);const d=await api('/threads?'+q,token);setThreads(d.threads||[])}catch(e){setError(e.message)}}
 async function loadDetail(t=thread,v=view,offset=ioOffset){
  if(!t)return;setLoading(true);try{setError('');
   if(v==='compare'){setData({});setLoading(false);return}
   const page=v==='model-io'?`?limit=50${offset==null?'':'&offset='+offset}`:'';
   const d=await api('/threads/'+esc(t)+'/'+v+page,token);
   if(v==='model-io'&&offset==null&&d.total>d.limit&&d.total-d.limit>0){setIoOffset(d.total-d.limit);return}
   setData(d)
  }catch(e){setError(e.message);setData(null)}finally{setLoading(false)}
 }
 useEffect(()=>{loadThreads()},[token,status]);
 useEffect(()=>{setIoOffset(null)},[thread,view,token]);
 useEffect(()=>{setData(null);if(thread)loadDetail()},[thread,view,token,ioOffset]);
 useEffect(()=>{if(!auto)return;const id=setInterval(()=>{loadThreads();loadDetail()},3000);return()=>clearInterval(id)},[auto,thread,view,token,ioOffset,status]);
 const shown=threads.filter(t=>!filter||t.id.includes(filter)||(t.agent||'').includes(filter));
 return <div class="app"><header><h1>threads3 dev</h1><div class="tabs">{views.map(v=><button class={view===v?'active':''} onClick={()=>setView(v)}>{labels[v]}</button>)}</div><button onClick={()=>{loadThreads();loadDetail()}}>Refresh</button><label class="muted small"><input type="checkbox" checked={auto} onChange={e=>setAuto(e.currentTarget.checked)}/> auto</label><div class="token"><input type="password" placeholder="Bearer token" value={token} onInput={e=>setToken(e.currentTarget.value)}/></div></header>
 <Err error={error}/><div class="layout"><aside class="side"><div class="filters"><input placeholder="Filter threads" value={filter} onInput={e=>setFilter(e.currentTarget.value)}/><select value={status} onChange={e=>setStatus(e.currentTarget.value)}><option value="">all statuses</option>{['running','paused','failed','done','ready','unknown','outcome_unknown'].map(s=><option>{s}</option>)}</select></div>
 <ul class="threads">{shown.map(t=><li class={thread===t.id?'selected':''} onClick={()=>setThread(t.id)}><div class="tid">{t.id}</div><div class="meta"><span>{t.agent||'no agent'}</span><span class={t.status}>{t.status}</span><span>{t.entries} entries</span></div></li>)}</ul></aside>
 <main class="main">{!thread?<div class="empty">Select a thread.</div>:loading&&!data?<div class="empty">Loading…</div>:<><div class="bar"><strong class="tid">{thread}</strong><span class="muted small">{labels[view]}</span></div>{view==='tree'&&<Tree data={data} token={token} thread={thread} openThread={setThread}/>} {view==='timeline'&&<Timeline data={data}/>} {view==='context'&&<ContextView data={data}/>} {view==='model-io'&&<ModelIO data={data} onPage={setIoOffset}/>} {view==='usage'&&<Usage data={data}/>} {view==='approvals'&&<Approvals data={data} token={token} thread={thread} reload={()=>{loadThreads();loadDetail()}}/>} {view==='compare'&&<Compare key={thread} data={data} token={token} thread={thread}/>} {view==='workflow'&&<Workflow data={data}/>} {view==='extensions'&&<Extensions data={data}/>}</>}</main></div></div>
}
render(<App/>,document.getElementById('app'));

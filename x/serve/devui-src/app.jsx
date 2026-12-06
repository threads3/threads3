import {render} from 'preact';
import {useEffect,useMemo,useState} from 'preact/hooks';

const apiBase='/v1/dev';
const views=['tree','timeline','context','model-io','usage'];
const labels={tree:'Tree',timeline:'Timeline',context:'Context','model-io':'Model I/O',usage:'Usage'};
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
async function api(path,token){
 const headers={};
 if(token){
  if(location.protocol==='http:'&&!loopbackHost())throw new Error('refusing to send a bearer token over non-loopback plain HTTP');
  headers.Authorization='Bearer '+token;
 }
 const r=await fetch(apiBase+path,{headers});
 if(!r.ok){let msg=r.status+' '+r.statusText;try{msg=(await r.json()).error||msg}catch{}throw new Error(msg)}
 return r.json();
}
function Field({name,value}){return <div class="row"><span class="muted small">{name}</span><span>{value}</span></div>}
function Json({value}){return <pre class="json">{jsonText(value)}</pre>}
function Err({error}){return error?<div class="errbox">{String(error)}</div>:null}

function Tree({data}){
 const [selected,setSelected]=useState(null);
 const entries=data?.entries||[];
 const byId=useMemo(()=>new Map(entries.map(e=>[e.id,e])),[entries]);
 const childCount=useMemo(()=>{const m=new Map();for(const e of entries)m.set(e.parent,(m.get(e.parent)||0)+1);return m},[entries]);
 const depth=e=>{let d=0,seen=new Set();let p=e?.parent;while(p&&byId.has(p)&&!seen.has(p)){seen.add(p);if((childCount.get(p)||0)>1)d++;p=byId.get(p).parent}return Math.min(d,10)};
 const sel=entries.find(e=>e.id===selected);
 return <div class="split"><div class="card"><h3>Entries <span class="muted small">{entries.length}{data?.truncated?' of '+data.total:''}</span></h3>
  <ul class="tree">{entries.map(e=><li key={e.id} class={(e.active?'active ':'')+(selected===e.id?'selected':'')} style={{paddingLeft:(depth(e)*14+4)+'px'}} onClick={()=>setSelected(e.id)}>
   <span class="key">{e.seq}</span> <strong>{e.type}</strong> <span class="muted small">{e.id.slice(0,8)}</span>{e.active&&<span class="pill active">active</span>}
  </li>)}</ul></div>
 <div class="card"><h3>Entry detail</h3>{sel?<><Field name="id" value={sel.id}/><Field name="type" value={sel.type}/><Field name="time" value={fmtTime(sel.time)}/><Json value={sel.data??sel}/></>:<div class="empty">Select an entry.</div>}</div></div>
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
 </div><div class="card"><h3>System sections</h3>{(data.system_sections||[]).map(x=><details><summary>{x.name} <span class="muted">{num(x.tokens)} tokens</span></summary><pre>{x.text}</pre></details>)}</div>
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
function Usage({data}){
 if(!data)return null;const models=Object.entries(data.models||{});
 return <div class="cards"><div class="usagegrid"><div class="card"><div class="muted small">input tokens</div><div class="num">{num(data.total?.input_tokens)}</div></div><div class="card"><div class="muted small">output tokens</div><div class="num">{num(data.total?.output_tokens)}</div></div><div class="card"><div class="muted small">unknown calls</div><div class="num">{num(data.unknown_calls)}</div></div></div>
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
 async function loadThreads(){try{setError('');const q=new URLSearchParams();if(status)q.set('status',status);const d=await api('/threads?'+q,token);setThreads(d.threads||[])}catch(e){setError(e.message)}}
 async function loadDetail(t=thread,v=view,offset=ioOffset){
  if(!t)return;setLoading(true);try{setError('');
   const page=v==='model-io'?`?limit=50${offset==null?'':'&offset='+offset}`:'';
   const d=await api('/threads/'+esc(t)+'/'+v+page,token);
   if(v==='model-io'&&offset==null&&d.total>d.limit&&d.total-d.limit>0){setIoOffset(d.total-d.limit);return}
   setData(d)
  }catch(e){setError(e.message);setData(null)}finally{setLoading(false)}
 }
 useEffect(()=>{loadThreads()},[token,status]);
 useEffect(()=>{setIoOffset(null)},[thread,view,token]);
 useEffect(()=>{setData(null);if(thread)loadDetail()},[thread,view,token,ioOffset]);
 const shown=threads.filter(t=>!filter||t.id.includes(filter)||(t.agent||'').includes(filter));
 return <div class="app"><header><h1>threads3 dev</h1><div class="tabs">{views.map(v=><button class={view===v?'active':''} onClick={()=>setView(v)}>{labels[v]}</button>)}</div><button onClick={()=>{loadThreads();loadDetail()}}>Refresh</button><div class="token"><input type="password" placeholder="Bearer token" value={token} onInput={e=>setToken(e.currentTarget.value)}/></div></header>
 <Err error={error}/><div class="layout"><aside class="side"><div class="filters"><input placeholder="Filter threads" value={filter} onInput={e=>setFilter(e.currentTarget.value)}/><select value={status} onChange={e=>setStatus(e.currentTarget.value)}><option value="">all statuses</option>{['running','paused','failed','done','ready','unknown','outcome_unknown'].map(s=><option>{s}</option>)}</select></div>
 <ul class="threads">{shown.map(t=><li class={thread===t.id?'selected':''} onClick={()=>setThread(t.id)}><div class="tid">{t.id}</div><div class="meta"><span>{t.agent||'no agent'}</span><span class={t.status}>{t.status}</span><span>{t.entries} entries</span></div></li>)}</ul></aside>
 <main class="main">{!thread?<div class="empty">Select a thread.</div>:loading&&!data?<div class="empty">Loading…</div>:<><div class="bar"><strong class="tid">{thread}</strong><span class="muted small">{labels[view]}</span></div>{view==='tree'&&<Tree data={data}/>} {view==='timeline'&&<Timeline data={data}/>} {view==='context'&&<ContextView data={data}/>} {view==='model-io'&&<ModelIO data={data} onPage={setIoOffset}/>} {view==='usage'&&<Usage data={data}/>}</>}</main></div></div>
}
render(<App/>,document.getElementById('app'));

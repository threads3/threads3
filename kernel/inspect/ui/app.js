'use strict'
// threads3 inspector: every value is rendered as text (textContent), never HTML.

const $ = (id) => document.getElementById(id)
const START = '__start__'
const END = '__end__'
const SVG = 'http://www.w3.org/2000/svg'
const ZH = {
 "A run is already in progress": "已有运行在进行中",
 "Approve": "批准",
 "Checkpoint": "Checkpoint",
 "Continue latest": "继续最新",
 "Conversation": "对话",
 "Copy failed": "复制失败",
 "Create fork": "创建分叉",
 "Created": "创建时间",
 "Filter channels": "筛选 channel",
 "Fork": "分叉",
 "Graph": "图",
 "Input must be a JSON object of channel writes": "输入必须是 channel 写入组成的 JSON 对象",
 "Input": "输入",
 "Live run": "实时运行",
 "Last live run": "上次实时运行",
 "Loading checkpoints…": "正在加载 checkpoint…",
 "Loading threads…": "正在加载线程…",
 "Loading…": "加载中…",
 "New input": "新输入",
 "Next": "下一步",
 "No channel matches.": "没有匹配的 channel。",
 "Empty state.": "状态为空。",
 "No checkpoint selected.": "未选择 checkpoint。",
 "Pick a thread on the left, or open one by id.": "从左侧选择线程，或按 id 打开。",
 "No checkpoints.": "没有 checkpoint。",
 "No thread matches.": "没有匹配的线程。",
 "No threads yet.": "还没有线程。",
 "Only the latest checkpoint can be resumed — use Time travel to branch from here.": "只能恢复最新的 checkpoint——要从这里改变历史，请用「时间旅行」分叉。",
 "Overview": "概览",
 "Parent": "父 checkpoint",
 "Ran in this step": "本步运行",
 "Raw channel writes": "原始 channel 写入",
 "Reject": "拒绝",
 "Replay": "重放",
 "Resume value as JSON — or a message to send with Reject": "恢复值（JSON）——或点「拒绝」时附带的说明",
 "Resume value": "恢复值",
 "Run with these writes": "用这些写入运行",
 "Send message": "发送消息",
 "Source": "来源",
 "State writes": "状态写入",
 "State": "状态",
 "This saver cannot list threads.": "当前存储无法列出线程。",
 "Open one by id below.": "请在下方按 id 打开。",
 "This thread could not be read.": "无法读取该线程。",
 "Time travel": "时间旅行",
 "Write a message first": "请先输入消息",
 "Resume with JSON": "用 JSON 恢复",
 "finished": "已完成",
 "waiting for input": "等待输入",
 "not finished": "未完成",
 "latest": "最新",
 "past checkpoint": "历史 checkpoint",
 "running": "运行中",
 "paused": "已暂停",
 "done": "完成",
 "next": "下一步",
 "ran in the live run": "本次运行已执行",
 "new": "新增",
 "edited": "已修改",
 "changed": "已变更",
 "changed only": "只看变化",
 "diff": "差异",
 "full": "全文",
 "outcome unknown": "结果未知",
 "Step ": "第 ",
 "step ": "第 ",
 "ran ": "运行 ",
 "next ": "下一步 ",
 "Copied ": "已复制 ",
 "Forked: ": "已分叉：",
 "Replay from step ": "从此步重放：第 ",
 "branch of step ": "分支自第 ",
 "compared with step ": "对比第 ",
 " messages": " 条消息",
 " new in this step": " 条为本步新增",
 "no new messages in this step": "本步没有新消息",
 "starts a new round on this thread": "在该线程上开始新一轮",
 "run the graph again from this checkpoint": "从这个 checkpoint 重新运行图",
 "write state as if a node had returned it": "以某个节点返回的形式写入状态",
 "Later steps are computed again on a new branch; the old ones stay in the history.": "后续步骤会在新分支上重新计算，原来的步骤仍保留在历史里。",
 "Message the agent… (⌘/Ctrl + Enter to send)": "给 agent 发消息…（⌘/Ctrl + Enter 发送）",
 "⏸ Waiting at ": "⏸ 等待于 ",
 "⏸ paused — answer the interrupt below": "⏸ 已暂停——请在下方回答",
 "■ finished": "■ 已完成",
 "Ran": "运行",
 " checkpoints · ": " 个 checkpoint · ",
 "Threads": "线程",
 "Filter threads": "筛选线程",
 "Open thread by id": "按 id 打开线程",
 "Open": "打开",
 "Auto-refresh": "自动刷新",
 "j / k: newer / older checkpoint": "j / k：较新 / 较旧的 checkpoint",
 "No thread selected": "未选择线程",
 "Mermaid source": "Mermaid 源码",
 "compiled topology — dashed edges are conditional routes and fan-outs": "编译后的拓扑——虚线为条件路由和扇出",
 "read-only": "只读",
 "read-write": "可读写",
 "Compare with": "对比",
 "parent checkpoint": "父 checkpoint",
 "Filter": "筛选",
 "Clear": "清除",
 "Showing steps where": "只显示运行了",
 "ran": "运行",
 "Click a node to filter the timeline": "点击节点可筛选时间线",
 "(input)": "（输入）",
 "(done)": "（结束）",
 "Load older": "加载更早的",
 "Export JSON": "导出 JSON",
 "Download this checkpoint as JSON": "把这个 checkpoint 下载为 JSON",
 "Model I/O": "模型输入输出",
 "this step": "本步",
 "error": "错误",
 "System prompt": "系统提示词",
 "chars": "字符",
 "Messages sent": "发送的消息",
 "Tools offered": "提供的工具",
 "Settings": "参数",
 "Reply": "回复",
 "Raw HTTP": "原始 HTTP",
 "attempts": "次请求",
 "Request body": "请求体",
 "Response body": "响应体",
 "truncated": "已截断",
 "No HTTP exchange (the model is not an HTTP adapter, e.g. a fake or local model).": "没有 HTTP 交互（该模型不是 HTTP 适配器，例如 fake 或本地模型）。",
 "No model calls recorded for this thread yet.": "该线程还没有记录到模型调用。",
 "model calls recorded": "次模型调用已记录",
 "in this step": "次在本步",
 "show all calls of the thread": "显示该线程的全部调用",
 "Exactly what the model received after every middleware, its reply, and the provider HTTP exchange (credentials are never recorded).": "模型在经过所有中间件之后实际收到的内容、它的回复，以及与供应商的 HTTP 交互（从不记录凭据）。",
 "cached": "缓存",
 "tokens": "token 数",
 "Model calls": "模型调用",
 "Model time": "模型耗时",
 "Input tokens": "输入 token",
 "Output tokens": "输出 token",
 "Cached input tokens": "缓存命中 token",
 "Errors": "错误",
 "Whole thread": "整个线程",
 "This step": "本步",
 "Middleware": "中间件",
 "Middleware chain": "中间件链",
 "active middleware in execution order": "按执行顺序展示当前生效的中间件",
 "No middleware configured.": "未配置中间件。",
 "Warnings": "警告",
 "Hooks": "钩子",
 "Tools": "工具",
 "Permissions": "权限",
 "Digest": "摘要",
 "restricted": "权限受限"
}
let LANG = (() => {
  try { const v = localStorage.getItem('threads3-inspector-lang'); if (v === 'zh' || v === 'en') return v } catch {}
  return (navigator.language || '').toLowerCase().startsWith('zh') ? 'zh' : 'en'
})()
// t translates a static UI string (thread data never goes through it)
const t = (s) => (LANG === 'zh' && ZH[s] !== undefined ? ZH[s] : s)
const stepLabel = (n) => (LANG === 'zh' ? '第 ' + n + ' 步' : 'Step ' + n)

const S = {
  info: { read_only: true, threads: false, chain: false }, threads: [], thread: '', history: [], sel: '', tab: 'overview', topo: null, chain: null,
  live: { running: new Set(), ran: new Set(), lines: [], active: false },
  node: '', // timeline filter: steps where this node ran
  limit: 100, // timeline page size (Load older raises it)
  cache: new Map(), // checkpoint id → full snapshot (values); checkpoints are immutable
  cmp: '', // compare with this checkpoint ('' = the parent)
}

// --- helpers ---------------------------------------------------------------

function el(tag, attrs, ...kids) {
  const e = document.createElement(tag)
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k === 'class') e.className = v
    else if (k.startsWith('on')) e.addEventListener(k.slice(2), v)
    else if (v !== undefined && v !== false && v !== null) e.setAttribute(k, v === true ? '' : v)
  }
  for (const k of kids.flat()) {
    if (k === null || k === undefined || k === false) continue
    e.append(k instanceof Node ? k : document.createTextNode(String(k)))
  }
  return e
}

async function api(path, body) {
  const opts = body === undefined ? {} : { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }
  const r = await fetch(path, opts)
  const data = await r.json().catch(() => ({}))
  if (!r.ok) throw new Error(data.error || r.status + ' ' + r.statusText)
  return data
}

let toastTimer
function toast(text, err) {
  const t = $('toast')
  t.textContent = text
  t.className = err ? 'err' : ''
  t.hidden = false
  clearTimeout(toastTimer)
  toastTimer = setTimeout(() => { t.hidden = true }, err ? 6000 : 2200)
}

const pretty = (v) => { try { return JSON.stringify(v, null, 2) } catch { return String(v) } }
const short = (id) => (id && id.length > 16 ? id.slice(0, 8) + '…' + id.slice(-5) : id || '')
const label = (n) => (n === START ? 'START' : n === END ? 'END' : n)
function ago(t) {
  if (!t) return ''
  const s = Math.max(0, (Date.now() - new Date(t).getTime()) / 1000)
  if (s < 60) return Math.floor(s) + 's ago'
  if (s < 3600) return Math.floor(s / 60) + 'm ago'
  if (s < 86400) return Math.floor(s / 3600) + 'h ago'
  return new Date(t).toLocaleDateString()
}
function sizeOf(v) {
  if (Array.isArray(v)) return v.length + ' items'
  if (v && typeof v === 'object') return Object.keys(v).length + ' keys'
  const n = pretty(v).length
  return n > 1024 ? (n / 1024).toFixed(1) + ' KB' : n + ' B'
}
function copyBtn(text, what) {
  return el('button', { class: 'copy', type: 'button', title: 'Copy ' + what, 'aria-label': 'copy ' + what, onclick: async (e) => {
    e.stopPropagation()
    e.preventDefault()
    try { await navigator.clipboard.writeText(text); toast('Copied ' + what) } catch { toast('Copy failed', true) }
  } }, '⧉')
}
function parseJSON(text, what) {
  try { return JSON.parse(text) } catch (e) { throw new Error(what + ' is not valid JSON: ' + e.message) }
}
function setHash() {
  const p = new URLSearchParams()
  if (S.thread) p.set('thread', S.thread)
  if (S.sel) p.set('cp', S.sel)
  if (S.tab !== 'overview') p.set('tab', S.tab)
  history.replaceState(null, '', '#' + p.toString())
}
const selected = () => S.history.find((s) => s.checkpoint_id === S.sel)
const byID = (id) => S.history.find((s) => s.checkpoint_id === id)
const loading = (text) => el('div', { class: 'loading' }, el('span', { class: 'spinner' }), text)

// lineDiff: LCS over lines (bounded); unchanged runs longer than 6 lines
// are collapsed to their edges.
function lineDiff(a, b) {
  const x = a.split('\n')
  const y = b.split('\n')
  if (x.length * y.length > 4e6) return null
  const n = x.length
  const m = y.length
  const L = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1))
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) L[i][j] = x[i] === y[j] ? L[i + 1][j + 1] + 1 : Math.max(L[i + 1][j], L[i][j + 1])
  const ops = []
  let i = 0
  let j = 0
  while (i < n || j < m) {
    if (i < n && j < m && x[i] === y[j]) { ops.push(['same', x[i]]); i++; j++ }
    else if (i < n && (j === m || L[i + 1][j] >= L[i][j + 1])) { ops.push(['del', x[i]]); i++ }
    else { ops.push(['add', y[j]]); j++ }
  }
  const out = []
  for (let k = 0; k < ops.length;) {
    if (ops[k][0] !== 'same') { out.push(ops[k]); k++; continue }
    let e = k
    while (e < ops.length && ops[e][0] === 'same') e++
    const run = ops.slice(k, e)
    if (run.length > 6) out.push(...run.slice(0, 2), ['gap', '… ' + (run.length - 4) + ' unchanged lines'], ...run.slice(-2))
    else out.push(...run)
    k = e
  }
  return out
}

function diffView(before, now) {
  const ops = lineDiff(before, now)
  if (!ops) return el('pre', {}, now)
  return el('div', { class: 'diff' }, ...ops.map(([k, line]) => el('div', { class: k === 'same' ? '' : k }, line)))
}

// --- graph drawing -----------------------------------------------------------

function svg(tag, attrs, ...kids) {
  const e = document.createElementNS(SVG, tag)
  for (const [k, v] of Object.entries(attrs || {})) if (v !== undefined) e.setAttribute(k, String(v))
  for (const k of kids) if (k) e.append(k instanceof Node ? k : document.createTextNode(String(k)))
  return e
}

// layers by shortest distance from START (back edges ignored), END last
function layout(topo) {
  const out = new Map()
  for (const e of topo.edges) {
    if (!e.to) continue
    if (!out.has(e.from)) out.set(e.from, [])
    out.get(e.from).push(e.to)
  }
  const layer = new Map([[START, 0]])
  const queue = [START]
  while (queue.length) {
    const n = queue.shift()
    for (const m of out.get(n) || []) if (m !== END && !layer.has(m)) { layer.set(m, layer.get(n) + 1); queue.push(m) }
  }
  let maxL = 0
  for (const n of topo.nodes) if (n !== END && layer.has(n)) maxL = Math.max(maxL, layer.get(n))
  for (const n of topo.nodes) if (!layer.has(n) && n !== END) layer.set(n, ++maxL)
  layer.set(END, maxL + 1)
  const rows = []
  for (const n of topo.nodes) (rows[layer.get(n)] = rows[layer.get(n)] || []).push(n)
  const W = (n) => Math.max(76, label(n).length * 7.4 + 28)
  const gap = 30
  const rowW = (r) => (r || []).reduce((a, n) => a + W(n) + gap, -gap)
  const width = Math.max(...rows.map(rowW), 220) + 120
  const pos = new Map()
  rows.forEach((r, i) => {
    let x = (width - rowW(r)) / 2
    for (const n of r || []) { pos.set(n, { x, y: 20 + i * 74, w: W(n), h: 32, layer: i }); x += W(n) + gap }
  })
  return { pos, width, height: 20 + rows.length * 74 }
}

function drawGraph(topo, mark, onNode) {
  const { pos, width, height } = layout(topo)
  const root = svg('svg', { class: 'graph', width, height, viewBox: `0 0 ${width} ${height}`, role: 'img', 'aria-label': 'graph' })
  root.append(svg('defs', {}, svg('marker', { id: 'arrow', viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' },
    svg('path', { d: 'M0,0 L10,5 L0,10 z' }))))
  const edges = svg('g', {})
  const nodes = svg('g', {})
  for (const e of topo.edges) {
    const a = pos.get(e.from)
    if (!a) continue
    if (!e.to) { // fan-out with undeclared targets
      const cx = a.x + a.w + 28
      const cy = a.y + a.h / 2
      edges.append(svg('path', { class: 'edge send', d: `M${a.x + a.w},${cy} L${cx - 14},${cy}`, 'marker-end': 'url(#arrow)' }))
      nodes.append(svg('g', { class: 'send' }, svg('circle', { cx, cy, r: 14 }), svg('text', { x: cx, y: cy }, 'send')))
      continue
    }
    const b = pos.get(e.to)
    if (!b) continue
    let d
    if (b.layer > a.layer) {
      const x1 = a.x + a.w / 2
      const x2 = b.x + b.w / 2
      const y1 = a.y + a.h
      const y2 = b.y
      d = `M${x1},${y1} C${x1},${y1 + 28} ${x2},${y2 - 28} ${x2},${y2}`
    } else { // back edge / same layer: around the right side
      const xr = Math.max(a.x + a.w, b.x + b.w) + 36
      d = `M${a.x + a.w},${a.y + a.h / 2} C${xr},${a.y + a.h / 2} ${xr},${b.y + b.h / 2} ${b.x + b.w},${b.y + b.h / 2}`
    }
    edges.append(svg('path', { class: 'edge ' + e.kind, d, 'marker-end': 'url(#arrow)' }))
  }
  for (const n of topo.nodes) {
    const p = pos.get(n)
    const m = mark(n)
    const real = n !== START && n !== END
    const cls = ['node', real ? '' : 'term', m, onNode && real ? 'clickable' : '', S.node === n ? 'filtered' : ''].filter(Boolean).join(' ')
    const g = svg('g', { class: cls }, svg('title', {}, label(n) + (m ? ' — ' + t(m) : '') + (onNode && real ? ' · ' + t('Click a node to filter the timeline') : '')),
      svg('rect', { x: p.x, y: p.y, width: p.w, height: p.h }), svg('text', { x: p.x + p.w / 2, y: p.y + p.h / 2 }, label(n)))
    if (onNode && real) g.addEventListener('click', () => onNode(n))
    nodes.append(g)
  }
  root.append(edges, nodes)
  return root
}

function legend() {
  return el('div', { class: 'legend' }, ...[['next', 'next'], ['paused', 'paused'], ['running', 'running'], ['ran', 'ran in the live run']]
    .map(([c, txt]) => el('span', {}, el('i', { class: 'l-' + c }), t(txt))))
}

function filterNode(n) {
  S.node = S.node === n ? '' : n
  showView('threads')
  renderHistory()
  renderDetail()
}

function marker(s) {
  const paused = new Set(((s && s.interrupts) || []).map((p) => p.node))
  const next = new Set(s ? s.next : [])
  return (n) => (S.live.running.has(n) ? 'running' : S.live.ran.has(n) ? 'ran' : paused.has(n) ? 'paused' : next.has(n) ? 'next' : '')
}

// --- live runs (Server-Sent Events) -------------------------------------------

function liveLine(kind, text) {
  S.live.lines.push({ kind, text })
  if (S.live.lines.length > 400) S.live.lines.shift()
  const box = document.querySelector('.live')
  if (box) { box.append(el('div', { class: 'k-' + kind }, text)); box.scrollTop = box.scrollHeight }
}

function describe(kind, ev) {
  const at = (LANG === 'zh' ? '第 ' + ev.step + ' 步' : 'step ' + ev.step) + (ev.node ? ' · ' + ev.node : '') + (ev.namespace && ev.namespace.length ? ' [' + ev.namespace.join(' / ') + ']' : '')
  switch (kind) {
    case 'task': return '▶ ' + at
    case 'updates': {
      const chans = Object.keys(ev.writes || {})
      return '✓ ' + at + ' → ' + (chans.length ? chans.join(', ') : 'no writes') + (ev.cached ? ' (cached)' : '')
    }
    case 'custom': return '• ' + at + ' ' + pretty(ev.value).slice(0, 400)
    case 'interrupt': return '⏸ paused: ' + (ev.interrupts || []).map((p) => p.node).join(', ')
    case 'values': return LANG === 'zh' ? '— 第 ' + ev.step + ' 步已提交' : '— step ' + ev.step + ' committed'
    default: return kind + ' ' + pretty(ev)
  }
}

async function runLive(thread, body) {
  if (S.live.active) { toast('A run is already in progress', true); return }
  S.live = { running: new Set(), ran: new Set(), lines: [], active: true }
  S.tab = 'overview'
  renderDetail()
  let final = null
  try {
    const r = await fetch('threads/' + encodeURIComponent(thread) + '/run?stream=1', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) })
    if (!r.ok) {
      const data = await r.json().catch(() => ({}))
      throw new Error(data.error || r.status + ' ' + r.statusText)
    }
    const reader = r.body.getReader()
    const dec = new TextDecoder()
    let buf = ''
    for (;;) {
      const { value, done } = await reader.read()
      if (done) break
      buf += dec.decode(value, { stream: true })
      let i
      while ((i = buf.indexOf('\n\n')) >= 0) {
        const chunk = buf.slice(0, i)
        buf = buf.slice(i + 2)
        let kind = 'message'
        let data = ''
        for (const line of chunk.split('\n')) {
          if (line.startsWith('event: ')) kind = line.slice(7)
          else if (line.startsWith('data: ')) data += line.slice(6)
        }
        const ev = data ? JSON.parse(data) : {}
        const own = !(ev.namespace && ev.namespace.length)
        if (kind === 'task' && own) S.live.running.add(ev.node)
        if (kind === 'updates' && own) { S.live.running.delete(ev.node); S.live.ran.add(ev.node) }
        if (kind === 'done') { final = ev; liveLine('done', ev.interrupted ? t('⏸ paused — answer the interrupt below') : t('■ finished')) }
        else if (kind === 'error') { liveLine('error', '✗ ' + ev.error); toast(ev.error, true) }
        else liveLine(kind, describe(kind, ev))
        refreshGraph()
      }
    }
  } catch (e) {
    liveLine('error', '✗ ' + e.message)
    toast(e.message, true)
  }
  S.live.active = false
  S.live.running.clear()
  if (final) S.sel = final.checkpoint_id || ''
  await loadHistory(!final)
}

function refreshGraph() {
  const box = document.querySelector('#detail .graph-box')
  if (box && S.topo) box.replaceChildren(drawGraph(S.topo, marker(selected()), filterNode))
}

// --- threads -----------------------------------------------------------------

function renderThreads() {
  const list = $('thread-list')
  const q = $('thread-filter').value.trim().toLowerCase()
  if (!S.info.threads) {
    list.replaceChildren(el('li', { class: 'empty' }, t('This saver cannot list threads.'), el('br'), t('Open one by id below.')))
    return
  }
  const shown = S.threads.filter((id) => !q || id.toLowerCase().includes(q))
  if (!shown.length) {
    list.replaceChildren(el('li', { class: 'empty' }, S.threads.length ? 'No thread matches.' : t('No threads yet.')))
    return
  }
  list.replaceChildren(...shown.map((id) => el('li', { class: 'item' + (id === S.thread ? ' sel' : ''), tabindex: 0,
    onclick: () => openThread(id), onkeydown: (e) => { if (e.key === 'Enter') openThread(id) } }, id)))
}

async function loadThreads() {
  if (!S.info.threads) { renderThreads(); return }
  if (!S.threads.length) $('thread-list').replaceChildren(loading('Loading threads…'))
  try { S.threads = (await api('threads?limit=500')).threads } catch (e) { toast(e.message, true) }
  renderThreads()
}

async function openThread(id, cp, tab) {
  S.thread = id
  S.sel = cp || ''
  if (tab) S.tab = tab
  S.live = { running: new Set(), ran: new Set(), lines: [], active: false }
  S.history = []
  S.node = ''
  S.cmp = ''
  S.cache = new Map()
  S.limit = 100
  $('thread-title').textContent = id
  $('thread-sub').textContent = ''
  $('history').replaceChildren(loading('Loading checkpoints…'))
  $('detail').replaceChildren(el('div', { class: 'detail-inner' }, loading('Loading…')))
  await loadHistory(true)
  renderThreads()
}

// --- timeline ------------------------------------------------------------------

async function loadHistory(reselect) {
  if (!S.thread) return
  try {
    S.history = (await api('threads/' + encodeURIComponent(S.thread) + '/history?values=0&limit=' + S.limit)).history
    // the latest checkpoint's pending interrupts change when it is resumed
    if (S.history[0]) S.cache.delete(S.history[0].checkpoint_id)
  } catch (e) {
    S.history = []
    $('thread-title').textContent = S.thread
    $('thread-sub').textContent = ''
    $('history').replaceChildren(el('li', { class: 'empty' }, e.message))
    $('detail').replaceChildren(emptyDetail('This thread could not be read.'))
    return
  }
  if (!selected() || (reselect && !S.sel)) S.sel = S.history.length ? S.history[0].checkpoint_id : ''
  renderHistory()
  renderDetail()
}

function statusOf(s) {
  if (s.interrupts && s.interrupts.length) return 'paused'
  return s.next.length ? 'next' : 'done'
}

function renderHistory() {
  $('thread-title').textContent = S.thread
  const latest = S.history[0]
  $('thread-sub').textContent = latest ? S.history.length + t(' checkpoints · ') + t(statusOf(latest) === 'done' ? 'finished' : statusOf(latest) === 'paused' ? 'waiting for input' : 'not finished') + ' · ' + ago(latest.created_at) : ''
  $('node-filter').replaceChildren(...(S.node ? [el('div', { class: 'filter-chip' }, t('Showing steps where') + ' ', el('span', { class: 'chip' }, S.node), ' ' + t('ran'),
    el('button', { class: 'btn tiny', type: 'button', onclick: () => filterNode(S.node) }, t('Clear')))] : []))
  if (!S.history.length) { $('history').replaceChildren(el('li', { class: 'empty' }, t('No checkpoints.'))); return }
  const ranIn = (s) => { const p = byID(s.parent_id); return p ? p.next : [] }
  const items = S.history.map((s, i) => [s, i]).filter(([s]) => !S.node || ranIn(s).includes(S.node))
  if (!items.length) { $('history').replaceChildren(el('li', { class: 'empty' }, t('No checkpoints.'))); return }
  const more = S.history.length >= S.limit
    ? el('li', { class: 'empty' }, el('button', { class: 'btn', type: 'button', onclick: () => { S.limit += 100; loadHistory(false) } }, t('Load older')))
    : null
  $('history').replaceChildren(...items.map(([s, i]) => {
    const st = statusOf(s)
    const parent = byID(s.parent_id)
    const fork = parent && S.history[i + 1] && S.history[i + 1].checkpoint_id !== s.parent_id
    const ran = parent ? parent.next : []
    const badges = []
    if (i === 0) badges.push(el('span', { class: 'badge info' }, t('latest')))
    if (fork) badges.push(el('span', { class: 'badge fork', title: 'branches from ' + s.parent_id }, (LANG === 'zh' ? '分支自第 ' + parent.step + ' 步' : 'branch of step ' + parent.step)))
    if (st === 'paused') badges.push(el('span', { class: 'badge warn' }, t('paused')))
    if (s.source && s.source !== 'loop') badges.push(el('span', { class: 'badge' }, s.source))
    return el('li', { class: 'item cp ' + st + (fork ? ' fork' : '') + (s.checkpoint_id === S.sel ? ' sel' : ''), tabindex: 0, 'data-cp': s.checkpoint_id,
      onclick: () => select(s.checkpoint_id), onkeydown: (e) => { if (e.key === 'Enter') select(s.checkpoint_id) } },
    el('span', { class: 'dot', title: st }, st === 'done' ? '✓' : st === 'paused' ? '⏸' : String(s.step)),
    el('div', {},
      el('div', { class: 'line1' }, el('strong', {}, stepLabel(s.step)), ...badges),
      ran.length ? el('div', { class: 'line2 small' }, el('span', { class: 'muted' }, t('ran ')), ...ran.map((n) => el('span', { class: 'chip ran' }, label(n)))) : null,
      el('div', { class: 'line2 muted small' }, s.next.length ? [t('next '), ...s.next.map((n) => el('span', { class: 'chip' }, label(n)))] : t('done')),
      el('div', { class: 'muted small mono', title: s.checkpoint_id }, short(s.checkpoint_id) + ' · ' + ago(s.created_at))))
  }), more)
  setHash()
}

function select(id) {
  S.sel = id
  if (S.cmp === id) S.cmp = ''
  renderHistory()
  renderDetail()
  const li = document.querySelector('[data-cp="' + CSS.escape(id) + '"]')
  if (li) li.scrollIntoView({ block: 'nearest' })
}

// --- detail ----------------------------------------------------------------------

function emptyDetail(text) {
  return el('div', { class: 'detail-inner' }, el('div', { class: 'card' }, el('div', { class: 'empty' }, text)))
}

// full fetches one checkpoint with its state values (cached)
async function full(id) {
  if (!S.cache.has(id)) {
    const snap = await api('threads/' + encodeURIComponent(S.thread) + '/state?checkpoint=' + encodeURIComponent(id))
    S.cache.set(id, snap)
    if (S.cache.size > 200) S.cache.delete(S.cache.keys().next().value)
  }
  return S.cache.get(id)
}

let renderSeq = 0
async function renderDetail() {
  const d = $('detail')
  const i = S.history.findIndex((s) => s.checkpoint_id === S.sel)
  if (i < 0) { d.replaceChildren(emptyDetail(S.thread ? t('No checkpoint selected.') : t('Pick a thread on the left, or open one by id.'))); return }
  const light = S.history[i]
  const cmpID = (S.cmp && S.cmp !== light.checkpoint_id && S.cmp) || light.parent_id || ''
  const seq = ++renderSeq
  if (!S.cache.has(light.checkpoint_id) || (cmpID && !S.cache.has(cmpID) && byID(cmpID))) {
    d.replaceChildren(el('div', { class: 'detail-inner' }, loading(t('Loading…'))))
  }
  let s, parent
  try {
    s = await full(light.checkpoint_id)
    parent = cmpID && byID(cmpID) ? await full(cmpID) : null
  } catch (e) {
    if (seq === renderSeq) d.replaceChildren(emptyDetail(e.message))
    return
  }
  if (seq !== renderSeq) return // a newer selection is rendering
  const msgs = Array.isArray(s.values && s.values.messages) ? s.values.messages : null
  const tabs = [['overview', t('Overview')], ...(msgs ? [['conversation', t('Conversation'), msgs.length]] : []), ['state', t('State'), Object.keys(s.values || {}).length]]
  if (S.info.model_io) tabs.push(['modelio', t('Model I/O')])
  if (!S.info.read_only) tabs.push(['travel', t('Time travel')])
  if (!tabs.some(([k]) => k === S.tab)) S.tab = 'overview'
  const st = statusOf(s)
  const head = el('div', { class: 'card' },
    el('div', { class: 'card-head' },
      el('strong', {}, stepLabel(s.step)),
      el('span', { class: 'badge ' + (st === 'done' ? 'ok' : st === 'paused' ? 'warn' : 'info') }, t(st === 'done' ? 'finished' : st === 'paused' ? 'waiting for input' : 'not finished')),
      i === 0 ? el('span', { class: 'badge info' }, t('latest')) : el('span', { class: 'badge' }, t('past checkpoint')),
      S.live.active ? el('span', { class: 'badge info' }, el('span', { class: 'pulse' }), t('running')) : null,
      el('span', { class: 'spacer' }),
      el('button', { class: 'btn tiny', type: 'button', title: t('Download this checkpoint as JSON'), onclick: () => download(s) }, t('Export JSON'))),
    el('div', { class: 'summary' },
      kv('Checkpoint', el('span', { class: 'mono', title: s.checkpoint_id }, short(s.checkpoint_id)), copyBtn(s.checkpoint_id, 'checkpoint id')),
      kv('Parent', s.parent_id ? el('span', { class: 'mono', title: s.parent_id }, short(s.parent_id)) : '—'),
      kv('Ran in this step', parent && parent.next.length ? parent.next.map((n) => el('span', { class: 'chip' }, label(n))) : '— ' + t('(input)')),
      kv('Next', s.next.length ? s.next.map((n) => el('span', { class: 'chip' }, label(n))) : '— ' + t('(done)')),
      kv('Created', new Date(s.created_at).toLocaleString()),
      kv('Source', s.source || '—')))
  const bar = el('div', { class: 'tabs', role: 'tablist' }, ...tabs.map(([k, lbl, n]) => el('button', { class: 'tab' + (S.tab === k ? ' active' : ''), type: 'button', role: 'tab',
    'aria-selected': S.tab === k ? 'true' : 'false', onclick: () => { S.tab = k; setHash(); renderDetail() } }, lbl, n !== undefined ? el('span', { class: 'count' }, String(n)) : null)))
  let body
  switch (S.tab) {
    case 'conversation': body = conversationTab(msgs, parent); break
    case 'state': body = stateTab(s, parent); break // parent = the compared checkpoint
    case 'travel': body = travelTab(s); break
    case 'modelio': body = await modelioTab(s); if (seq !== renderSeq) return; break
    default: body = overviewTab(s, i === 0)
  }
  d.replaceChildren(el('div', { class: 'detail-inner' }, head, bar, body))
  setHash()
}

// compareSelect picks the checkpoint the state and conversation tabs compare with
function compareSelect(s) {
  const sel = el('select', { class: 'field', 'aria-label': t('Compare with') },
    el('option', { value: '' }, t('parent checkpoint')),
    ...S.history.filter((x) => x.checkpoint_id !== s.checkpoint_id).map((x) => el('option', { value: x.checkpoint_id, selected: S.cmp === x.checkpoint_id },
      stepLabel(x.step) + ' · ' + short(x.checkpoint_id))))
  sel.addEventListener('change', () => { S.cmp = sel.value; renderDetail() })
  return el('label', { class: 'toggle small' }, el('span', {}, t('Compare with')), sel)
}

// download saves a checkpoint as a JSON file (a blob URL, no server round trip)
function download(s) {
  const url = URL.createObjectURL(new Blob([pretty(s)], { type: 'application/json' }))
  const a = el('a', { href: url, download: (s.thread_id + '-step' + s.step + '-' + s.checkpoint_id).replace(/[^\w.-]+/g, '_') + '.json' })
  document.body.append(a)
  a.click()
  a.remove()
  setTimeout(() => URL.revokeObjectURL(url), 1000)
}

function kv(k, ...v) { return el('div', {}, el('div', { class: 'k' }, t(k)), el('div', { class: 'v' }, ...v)) }

function overviewTab(s, latest) {
  const out = []
  for (const p of s.interrupts || []) out.push(interruptCard(s, p, latest))
  if (S.live.lines.length || S.live.active) {
    out.push(el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, S.live.active ? 'Live run' : t('Last live run')),
      S.live.active ? el('span', { class: 'pulse' }) : null),
    el('div', { class: 'live', 'aria-live': 'polite' }, ...S.live.lines.map((l) => el('div', { class: 'k-' + l.kind }, l.text)))))
  }
  if (S.topo) out.push(el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, t('Graph')), legend()), el('div', { class: 'graph-box' }, drawGraph(S.topo, marker(s), filterNode))))
  if (!S.info.read_only && latest && !(s.interrupts && s.interrupts.length)) out.push(inputCard(s))
  return el('div', {}, ...out)
}

function interruptCard(s, p, latest) {
  const kids = [el('div', { class: 'title' }, t('⏸ Waiting at '), el('span', { class: 'chip' }, p.node || '?'), p.unknown ? el('span', { class: 'badge err' }, t('outcome unknown')) : null),
    el('div', { class: 'muted small mono' }, p.id),
    el('pre', {}, p.unknown ? 'A side effect may or may not have happened. Reconcile with {"applied": true} or {"applied": false}.\n\n' + pretty(p.value) : pretty(p.value))]
  if (!S.info.read_only && latest) {
    const ta = el('textarea', { 'aria-label': 'resume value (JSON) or reject message', placeholder: t('Resume value as JSON — or a message to send with Reject') })
    const row = el('div', { class: 'row' })
    const allowed = p.value && Array.isArray(p.value.allowed) ? p.value.allowed : []
    if (allowed.includes('approve')) row.append(el('button', { class: 'btn primary', type: 'button', onclick: () => runLive(s.thread_id, { resume: { type: 'approve' } }) }, t('Approve')))
    if (allowed.includes('reject')) row.append(el('button', { class: 'btn danger', type: 'button', onclick: () => runLive(s.thread_id, { resume: { type: 'reject', message: ta.value.trim() || undefined } }) }, t('Reject')))
    row.append(el('button', { class: 'btn', type: 'button', onclick: () => {
      try { runLive(s.thread_id, { resume: parseJSON(ta.value.trim() || 'null', t('Resume value')) }) } catch (e) { toast(e.message, true) }
    } }, t('Resume with JSON')))
    kids.push(ta, row)
  } else if (!latest) {
    kids.push(el('p', { class: 'hint' }, t('Only the latest checkpoint can be resumed — use Time travel to branch from here.')))
  }
  return el('div', { class: 'callout warn' }, ...kids)
}

function newID() {
  return 'msg-ui-' + (crypto.randomUUID ? crypto.randomUUID() : Date.now().toString(36) + Math.random().toString(36).slice(2))
}

function inputCard(s) {
  const isAgent = Array.isArray(s.values && s.values.messages)
  const raw = el('textarea', { 'aria-label': 'input writes (JSON object)', placeholder: '{"channel": value, …} — written through the reducers from START' })
  raw.value = '{}'
  const sendRaw = () => {
    try {
      const v = parseJSON(raw.value.trim() || '{}', t('Input'))
      if (typeof v !== 'object' || Array.isArray(v) || v === null) throw new Error('Input must be a JSON object of channel writes')
      runLive(s.thread_id, { input: v })
    } catch (e) { toast(e.message, true) }
  }
  const body = el('div', { class: 'card-body' })
  if (isAgent) {
    const text = el('textarea', { 'aria-label': 'user message', placeholder: t('Message the agent… (⌘/Ctrl + Enter to send)') })
    const send = () => {
      const t = text.value.trim()
      if (!t) { toast('Write a message first', true); return }
      runLive(s.thread_id, { input: { messages: [{ id: newID(), role: 'user', content: [{ type: 'text', text: t }], created_at: new Date().toISOString() }] } })
    }
    text.addEventListener('keydown', (e) => { if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) send() })
    body.append(text, el('div', { class: 'row' }, el('button', { class: 'btn primary', type: 'button', onclick: send }, t('Send message'))),
      el('details', { class: 'tool' }, el('summary', {}, t('Raw channel writes')), el('div', { class: 'card-body' }, raw, el('div', { class: 'row' }, el('button', { class: 'btn', type: 'button', onclick: sendRaw }, t('Run with these writes'))))))
  } else {
    body.append(raw, el('div', { class: 'row' }, el('button', { class: 'btn primary', type: 'button', onclick: sendRaw }, t('Run with these writes'))))
  }
  return el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, t('New input')), el('span', { class: 'muted small' }, t('starts a new round on this thread'))), body)
}

// --- conversation ------------------------------------------------------------------

function blockView(b) {
  switch (b.type) {
    case 'text': return el('div', { class: 'text' }, b.text || '')
    case 'thinking': return el('details', { class: 'tool' }, el('summary', {}, '💭 thinking'), el('pre', {}, b.text || b.thinking || ''))
    case 'tool_use': return el('details', { class: 'tool' }, el('summary', {}, '→ ' + (b.tool_name || b.name || 'tool') + ' ', el('span', { class: 'muted mono' }, short(b.tool_call_id || ''))), el('pre', {}, pretty(b.input)))
    case 'tool_result': {
      const inner = Array.isArray(b.content) ? b.content.map((c) => (c.type === 'text' ? c.text : '[' + c.type + ']')).join('\n') : (b.text || pretty(b.content))
      return el('details', { class: 'tool' + (b.is_error ? ' err' : '') }, el('summary', {}, (b.is_error ? '✗ error from ' : '← result of ') + (b.tool_name || 'tool') + ' ', el('span', { class: 'muted mono' }, short(b.tool_call_id || ''))), el('pre', {}, inner))
    }
    default: return el('div', { class: 'muted small' }, '[' + (b.type || 'block') + ']')
  }
}

function conversationTab(msgs, parent, plain) {
  const before = parent && Array.isArray(parent.values && parent.values.messages) ? parent.values.messages : null
  const old = new Map((before || []).map((b) => [b.id, pretty(b.content)]))
  let added = 0
  const bubbles = msgs.map((m) => {
    let mark = ''
    if (before) mark = !old.has(m.id) ? 'new' : old.get(m.id) !== pretty(m.content) ? 'edited' : ''
    if (mark === 'new') added++
    const blocks = Array.isArray(m.content) ? m.content : [{ type: 'text', text: pretty(m.content) }]
    return el('div', { class: 'bubble ' + (m.role || '') + (mark ? ' ' + mark : '') },
      el('div', { class: 'who' }, el('strong', {}, m.role || 'message'), m.model ? el('span', {}, m.model) : null,
        mark ? el('span', { class: 'badge ' + (mark === 'new' ? 'ok' : 'warn') }, t(mark)) : null),
      ...blocks.map(blockView))
  })
  if (plain) return el('div', { class: 'chat' }, ...bubbles)
  return el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, msgs.length + t(' messages')), compareSelect(selected()),
    before ? el('span', { class: 'muted small' }, added ? added + ' new in this step' : t('no new messages in this step')) : null),
  el('div', { class: 'chat' }, ...bubbles))
}

// --- state ---------------------------------------------------------------------------

function stateTab(s, parent) {
  const values = s.values || {}
  const before = parent && parent.values
  const filter = el('input', { class: 'field', placeholder: t('Filter channels'), 'aria-label': 'filter channels' })
  const onlyChanged = el('input', { type: 'checkbox' })
  const list = el('div', {})
  const draw = () => {
    const q = filter.value.trim().toLowerCase()
    const names = Object.keys(values).sort().filter((k) => !q || k.toLowerCase().includes(q))
    const items = []
    for (const k of names) {
      const now = pretty(values[k])
      const change = before ? (!(k in before) ? 'new' : pretty(before[k]) !== now ? 'changed' : '') : ''
      if (onlyChanged.checked && !change) continue
      const body = el('div', {}, change === 'changed' ? diffView(pretty(before[k]), now) : el('pre', {}, now))
      let seg = null
      if (change === 'changed') {
        const bDiff = el('button', { type: 'button', class: 'on' }, t('diff'))
        const bFull = el('button', { type: 'button' }, t('full'))
        const show = (diff) => (e) => {
          e.preventDefault()
          e.stopPropagation()
          bDiff.classList.toggle('on', diff)
          bFull.classList.toggle('on', !diff)
          body.replaceChildren(diff ? diffView(pretty(before[k]), now) : el('pre', {}, now))
        }
        bDiff.addEventListener('click', show(true))
        bFull.addEventListener('click', show(false))
        seg = el('span', { class: 'seg' }, bDiff, bFull)
      }
      items.push(el('details', { class: 'state-item', open: names.length <= 4 || change !== '' },
        el('summary', {}, el('span', { class: 'name mono' }, k), el('span', { class: 'muted small' }, sizeOf(values[k])),
          change ? el('span', { class: 'badge ' + (change === 'new' ? 'ok' : 'warn') }, t(change)) : null, el('span', { class: 'spacer' }), seg, copyBtn(now, k)),
        body))
    }
    list.replaceChildren(...(items.length ? items : [el('div', { class: 'empty' }, Object.keys(values).length ? 'No channel matches.' : t('Empty state.'))]))
  }
  filter.addEventListener('input', draw)
  onlyChanged.addEventListener('change', draw)
  draw()
  return el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, t('State')),
    compareSelect(s), el('span', { class: 'spacer' }),
    before ? el('label', { class: 'toggle small' }, onlyChanged, el('span', {}, t('changed only'))) : null,
    el('div', {}, filter)), list)
}

// --- model I/O ----------------------------------------------------------------------

// rawBody shows a captured HTTP body: indented when it is JSON, SSE
// streams line by line as received
function rawBody(text) {
  try { return pretty(JSON.parse(text)) } catch { return text }
}

function section(title, open, ...kids) {
  return el('details', { class: 'tool', open }, el('summary', {}, title), el('div', { class: 'pad' }, ...kids))
}

function modelCallCard(c, here) {
  let req = {}
  try { req = typeof c.request === 'string' ? JSON.parse(c.request) : c.request || {} } catch {}
  const msgs = req.messages || []
  const tools = req.tools || []
  const settings = Object.fromEntries(Object.entries(req).filter(([k]) => !['system', 'messages', 'tools'].includes(k)))
  const head = el('div', { class: 'card-head' },
    el('strong', {}, c.model || c.provider || 'model'), c.provider ? el('span', { class: 'muted small' }, c.provider) : null,
    c.agent ? el('span', { class: 'badge violet' }, c.agent) : null,
    el('span', { class: 'badge' }, stepLabel(c.step)), here ? el('span', { class: 'badge info' }, t('this step')) : null,
    el('span', { class: 'badge' }, c.duration_ms + ' ms'), usageBadge(c.response && c.response.usage), c.error ? el('span', { class: 'badge err' }, t('error')) : null,
    el('span', { class: 'spacer' }), el('span', { class: 'muted small' }, new Date(c.started_at).toLocaleTimeString()),
    copyBtn(pretty(c), 'model call'))
  const body = el('div', { class: 'card-body' })
  if (c.error) body.append(el('div', { class: 'callout warn' }, el('pre', {}, c.error)))
  body.append(
    section(t('System prompt') + (req.system ? ' · ' + req.system.length + ' ' + t('chars') : ''), false, el('pre', {}, req.system || '—')),
    section(t('Messages sent') + ' · ' + msgs.length, false, conversationTab(msgs, null, true)),
    section(t('Tools offered') + ' · ' + tools.length, false, ...(tools.length ? tools.map((x) => el('details', { class: 'tool' },
      el('summary', {}, x.name, el('span', { class: 'muted' }, ' — ' + (x.description || '').slice(0, 120))), el('pre', {}, pretty(x.input_schema)))) : ['—'])),
    section(t('Settings'), false, el('pre', {}, Object.keys(settings).length ? pretty(settings) : '—')),
    section(t('Reply'), true, c.response ? conversationTab([c.response], null, true) : el('div', { class: 'muted' }, '—')))
  const raw = c.raw || []
  body.append(section(t('Raw HTTP') + ' · ' + raw.length + ' ' + t('attempts'), false,
    ...(raw.length ? raw.map((a, k) => el('div', { class: 'card' },
      el('div', { class: 'card-head' }, el('strong', {}, '#' + (k + 1)), el('span', { class: 'mono small' }, a.method + ' ' + a.url),
        el('span', { class: 'badge ' + (a.status >= 200 && a.status < 300 ? 'ok' : 'err') }, a.status ? String(a.status) : (a.error ? t('error') : '—')),
        el('span', { class: 'badge' }, a.duration_ms + ' ms')),
      el('div', { class: 'card-body' },
        a.error ? el('div', { class: 'callout warn' }, el('pre', {}, a.error)) : null,
        section(t('Request body') + ' · ' + a.request_bytes + ' B' + (a.request_truncated ? ' (' + t('truncated') + ')' : ''), false, el('pre', {}, rawBody(a.request || '')), copyBtn(a.request || '', 'request body')),
        section(t('Response body') + ' · ' + a.response_bytes + ' B' + (a.response_truncated ? ' (' + t('truncated') + ')' : ''), false, el('pre', {}, rawBody(a.response || '')), copyBtn(a.response || '', 'response body')))))
      : [el('div', { class: 'muted' }, t('No HTTP exchange (the model is not an HTTP adapter, e.g. a fake or local model).'))])))
  return el('div', { class: 'card' }, head, body)
}

function usageBadge(u) {
  if (!u) return null
  const parts = [(u.input_tokens || 0) + ' in', (u.output_tokens || 0) + ' out']
  if (u.cache_read_tokens) parts.push(u.cache_read_tokens + ' ' + t('cached'))
  return el('span', { class: 'badge', title: t('tokens') }, parts.join(' / '))
}

function totals(calls) {
  const sum = { n: calls.length, ms: 0, in: 0, out: 0, cached: 0, errors: 0 }
  for (const c of calls) {
    sum.ms += c.duration_ms || 0
    const u = c.response && c.response.usage
    if (u) { sum.in += u.input_tokens || 0; sum.out += u.output_tokens || 0; sum.cached += u.cache_read_tokens || 0 }
    if (c.error) sum.errors++
  }
  return el('div', { class: 'summary' },
    kv('Model calls', String(sum.n)), kv('Model time', (sum.ms / 1000).toFixed(2) + ' s'),
    kv('Input tokens', String(sum.in)), kv('Output tokens', String(sum.out)),
    kv('Cached input tokens', String(sum.cached)), kv('Errors', String(sum.errors)))
}

async function modelioTab(s) {
  let calls = []
  try { calls = (await api('threads/' + encodeURIComponent(s.thread_id) + '/model-io')).calls || [] } catch (e) { return emptyDetail(e.message) }
  const here = (c) => c.checkpoint_id && c.checkpoint_id === s.parent_id
  const mine = calls.filter(here)
  const all = el('input', { type: 'checkbox' })
  all.checked = S.mioAll || !mine.length
  const list = el('div', {})
  const sums = el('div', { class: 'card' })
  const draw = () => {
    S.mioAll = all.checked
    const shown = (all.checked ? calls : mine).slice().reverse()
    sums.replaceChildren(el('div', { class: 'card-head' }, el('strong', {}, t(all.checked ? 'Whole thread' : 'This step'))), totals(shown))
    list.replaceChildren(...(shown.length ? shown.map((c) => modelCallCard(c, here(c))) : [el('div', { class: 'card' }, el('div', { class: 'empty' }, t('No model calls recorded for this thread yet.')))]))
  }
  all.addEventListener('change', draw)
  draw()
  return el('div', {}, el('div', { class: 'row', role: 'group' },
    el('span', { class: 'muted small' }, calls.length + ' ' + t('model calls recorded') + ' · ' + mine.length + ' ' + t('in this step')),
    el('span', { class: 'spacer' }), el('label', { class: 'toggle small' }, all, el('span', {}, t('show all calls of the thread')))),
  el('p', { class: 'hint' }, t('Exactly what the model received after every middleware, its reply, and the provider HTTP exchange (credentials are never recorded).')), sums, list)
}

// --- time travel ---------------------------------------------------------------------

function travelTab(s) {
  const node = el('input', { class: 'field', placeholder: 'as node (optional, e.g. ' + (s.next[0] ? label(s.next[0]) : 'a node name') + ')', 'aria-label': 'as node' })
  const ta = el('textarea', { 'aria-label': 'state writes (JSON object)', placeholder: '{"channel": value, …} — written through the reducers' })
  ta.value = '{}'
  return el('div', {},
    el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, t('Replay')), el('span', { class: 'muted small' }, t('run the graph again from this checkpoint'))),
      el('div', { class: 'card-body' }, el('p', { class: 'hint' }, t('Later steps are computed again on a new branch; the old ones stay in the history.')),
        el('div', { class: 'row' }, el('button', { class: 'btn primary', type: 'button', onclick: () => runLive(s.thread_id, { checkpoint: s.checkpoint_id }) }, (LANG === 'zh' ? '从第 ' + s.step + ' 步重放' : 'Replay from step ' + s.step)),
          el('button', { class: 'btn', type: 'button', onclick: () => runLive(s.thread_id, {}) }, t('Continue latest'))))),
    el('div', { class: 'card' }, el('div', { class: 'card-head' }, el('strong', {}, t('Fork')), el('span', { class: 'muted small' }, t('write state as if a node had returned it'))),
      el('div', { class: 'card-body' }, ta, el('div', { class: 'row' }, node, el('button', { class: 'btn', type: 'button', onclick: async () => {
        try {
          const values = parseJSON(ta.value.trim() || '{}', t('State writes'))
          const r = await api('threads/' + encodeURIComponent(s.thread_id) + '/state', { checkpoint: s.checkpoint_id, as_node: node.value.trim(), values })
          toast('Forked: ' + short(r.checkpoint_id))
          S.sel = r.checkpoint_id
          S.tab = 'overview'
          await loadHistory(false)
        } catch (e) { toast(e.message, true) }
      } }, t('Create fork'))))))
}

// --- graph view, refresh, keys ----------------------------------------------------------

async function loadGraph() {
  try {
    const g = await api('graph')
    S.topo = g.topology
    $('graph').textContent = g.mermaid
    $('graph-svg').replaceChildren(drawGraph(S.topo, marker(selected()), filterNode))
  } catch (e) { $('graph').textContent = e.message }
}

function renderChain() {
  const box = $('chain-body')
  if (!S.chain) { box.replaceChildren(loading(t('Loading…'))); return }
  const entries = Array.isArray(S.chain.middleware) ? S.chain.middleware : []
  const warnings = Array.isArray(S.chain.warnings) ? S.chain.warnings : []
  const kids = []
  if (S.chain.digest) {
    kids.push(el('div', { class: 'row small' }, el('span', { class: 'muted' }, t('Digest') + ': '), el('span', { class: 'mono' }, S.chain.digest), copyBtn(S.chain.digest, 'chain digest')))
  }
  if (warnings.length) {
    kids.push(el('div', { class: 'card' },
      el('div', { class: 'card-head' }, el('strong', {}, t('Warnings')), el('span', { class: 'badge warn' }, String(warnings.length))),
      el('div', { class: 'card-body' }, ...warnings.map((w) => el('div', { class: 'small' }, w)))))
  }
  if (!entries.length) {
    kids.push(el('div', { class: 'empty' }, t('No middleware configured.')))
  } else {
    for (let i = 0; i < entries.length; i++) {
      const m = entries[i]
      const badges = []
      if (m.phase) badges.push(el('span', { class: 'badge info' }, 'phase ' + m.phase))
      if (m.fail) badges.push(el('span', { class: 'badge ' + (m.fail === 'open' ? 'warn' : '') }, 'fail-' + m.fail))
      if (m.restricted) badges.push(el('span', { class: 'badge warn' }, t('restricted')))
      const rows = []
      if (m.hooks && m.hooks.length) rows.push(kv(t('Hooks'), m.hooks.map((h) => el('span', { class: 'chip' }, h))))
      if (m.tools && m.tools.length) rows.push(kv(t('Tools'), m.tools.map((n) => el('span', { class: 'chip' }, n))))
      if (m.permissions && m.permissions.length) rows.push(kv(t('Permissions'), m.permissions.map((p) => el('span', { class: 'chip' }, p))))
      kids.push(el('div', { class: 'card' },
        el('div', { class: 'card-head' },
          el('strong', {}, (i + 1) + '. ' + (m.name || '')),
          m.type ? el('span', { class: 'muted small mono' }, m.type) : null,
          ...badges,
          el('span', { class: 'spacer' }),
          m.config_digest ? el('span', { class: 'muted small mono', title: 'config digest' }, m.config_digest) : null),
        rows.length ? el('div', { class: 'summary' }, ...rows) : null))
    }
  }
  box.replaceChildren(...kids)
}

async function loadChain() {
  if (!S.info.chain) return
  try {
    S.chain = await api('chain')
    renderChain()
  } catch (e) { $('chain-body').replaceChildren(el('div', { class: 'empty' }, e.message)) }
}

function showView(name) {
  $('view-threads').hidden = name !== 'threads'
  $('view-graph').hidden = name !== 'graph'
  $('view-chain').hidden = name !== 'chain'
  $('tab-threads').classList.toggle('active', name === 'threads')
  $('tab-graph').classList.toggle('active', name === 'graph')
  $('tab-chain').classList.toggle('active', name === 'chain')
  if (name === 'graph') loadGraph()
  if (name === 'chain') loadChain()
}

let timer
function auto(on) {
  clearInterval(timer)
  if (on) timer = setInterval(() => { if (!S.live.active) { loadThreads(); loadHistory(false) } }, 2000)
}

function onKey(e) {
  if (e.target.closest('input, textarea, [contenteditable]') || e.metaKey || e.ctrlKey || e.altKey) return
  const i = S.history.findIndex((s) => s.checkpoint_id === S.sel)
  if (e.key === 'j' && i > 0) select(S.history[i - 1].checkpoint_id)
  else if (e.key === 'k' && i >= 0 && i < S.history.length - 1) select(S.history[i + 1].checkpoint_id)
  else if (e.key === 'r') { loadThreads(); loadHistory(false) }
  else if (e.key === '/') { e.preventDefault(); $('thread-filter').focus() }
}

// resizable panes: two handles between the columns, widths remembered
function resizable() {
  const panes = $('view-threads')
  const key = 'threads3-inspector-panes'
  let w = [240, 320]
  try { const v = JSON.parse(localStorage.getItem(key) || 'null'); if (Array.isArray(v) && v.length === 2) w = v.map(Number) } catch {}
  const apply = () => {
    panes.style.gridTemplateColumns = w[0] + 'px ' + w[1] + 'px minmax(0, 1fr)'
    h0.style.left = w[0] + 'px'
    h1.style.left = (w[0] + w[1]) + 'px'
  }
  const h0 = el('div', { class: 'resizer', role: 'separator', 'aria-label': 'resize threads' })
  const h1 = el('div', { class: 'resizer', role: 'separator', 'aria-label': 'resize timeline' })
  for (const [h, idx] of [[h0, 0], [h1, 1]]) {
    h.addEventListener('pointerdown', (e) => {
      e.preventDefault()
      h.setPointerCapture(e.pointerId)
      h.classList.add('drag')
      document.body.classList.add('resizing')
      const x0 = e.clientX
      const w0 = w[idx]
      const move = (ev) => { w[idx] = Math.min(600, Math.max(160, w0 + ev.clientX - x0)); apply() }
      const up = () => {
        h.removeEventListener('pointermove', move)
        h.classList.remove('drag')
        document.body.classList.remove('resizing')
        try { localStorage.setItem(key, JSON.stringify(w)) } catch {}
      }
      h.addEventListener('pointermove', move)
      h.addEventListener('pointerup', up, { once: true })
    })
    h.addEventListener('dblclick', () => { w = [240, 320]; apply(); try { localStorage.removeItem(key) } catch {} })
  }
  panes.append(h0, h1)
  apply()
}

function applyStatic() {
  document.documentElement.lang = LANG === 'zh' ? 'zh-CN' : 'en'
  $('lang').textContent = LANG === 'zh' ? 'EN' : '中'
  $('tab-threads').textContent = t('Threads')
  $('tab-graph').textContent = t('Graph')
  $('tab-chain').textContent = t('Middleware')
  $('tab-chain').hidden = !S.info.chain
  $('auto-label').textContent = t('Auto-refresh')
  $('thread-filter').placeholder = t('Filter threads')
  $('thread-id').placeholder = t('Open thread by id')
  $('open-btn').textContent = t('Open')
  $('keys-hint').textContent = t('j / k: newer / older checkpoint')
  $('graph-title').textContent = t('Graph')
  $('graph-hint').textContent = t('compiled topology — dashed edges are conditional routes and fan-outs')
  $('mermaid-title').textContent = t('Mermaid source')
  $('chain-title').textContent = t('Middleware chain')
  $('chain-hint').textContent = t('active middleware in execution order')
  if (!S.thread) $('thread-title').textContent = t('No thread selected')
  const mode = $('mode')
  mode.textContent = t(S.info.read_only ? 'read-only' : 'read-write')
  mode.className = 'badge ' + (S.info.read_only ? '' : 'warn')
}

function setLang(l) {
  LANG = l
  try { localStorage.setItem('threads3-inspector-lang', l) } catch {}
  applyStatic()
  renderThreads()
  if (S.history.length) renderHistory()
  renderDetail()
  if (S.topo) $('graph-svg').replaceChildren(drawGraph(S.topo, marker(selected()), filterNode))
  if (S.chain) renderChain()
}

async function start() {
  resizable()
  $('lang').addEventListener('click', () => setLang(LANG === 'zh' ? 'en' : 'zh'))
  try { S.info = await api('info') } catch (e) { toast(e.message, true) }
  applyStatic()
  $('tab-threads').addEventListener('click', () => showView('threads'))
  $('tab-graph').addEventListener('click', () => showView('graph'))
  $('tab-chain').addEventListener('click', () => showView('chain'))
  $('auto').addEventListener('change', (e) => auto(e.target.checked))
  $('refresh').addEventListener('click', () => { loadThreads(); loadHistory(false) })
  $('thread-filter').addEventListener('input', renderThreads)
  $('open-thread').addEventListener('submit', (e) => {
    e.preventDefault()
    const id = $('thread-id').value.trim()
    if (id) openThread(id)
  })
  document.addEventListener('keydown', onKey)
  await loadGraph()
  await loadThreads()
  const p = new URLSearchParams(location.hash.slice(1))
  if (p.get('thread')) openThread(p.get('thread'), p.get('cp') || '', p.get('tab') || '')
  else if (S.threads.length === 1) openThread(S.threads[0])
  else renderDetail()
}

start()

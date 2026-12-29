/* StrmCache 管理界面公共脚本（四个页面共用：顶部栏、配置读取/保存、轮询） */
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
let CONFIG = null;
let META = { admin_port: 5210, version: '', allowed_cache_roots: [] };
let dirty = false;
let overviewTimer = null;
let PAGE = { onConfig: null, onOverview: null, collect: null, pollMs: 1000 };

function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}
function dispWidth(ch) { return ch.codePointAt(0) > 0x2e80 ? 2 : 1; }
function midTruncate(s, maxW) {
  s = String(s == null ? '' : s);
  if (!s) return '';
  const arr = Array.from(s);
  let total = 0;
  for (const ch of arr) total += dispWidth(ch);
  if (total <= maxW) return s;
  const tailW = Math.min(Math.floor(maxW * 0.45), 30);
  let tail = '', tw = 0, ti = arr.length;
  for (let i = arr.length - 1; i >= 0 && tw < tailW; i--) {
    const cw = dispWidth(arr[i]);
    if (tw + cw > tailW) break;
    tail = arr[i] + tail; tw += cw; ti = i;
  }
  // 避免从单词中间截断：若截断点落在单词内部，向后跳到下一个分隔符
  const SEP = /[\s\/\-_.\[\]()（）【】「」]/;
  if (ti > 0 && !SEP.test(arr[ti - 1]) && !SEP.test(arr[ti])) {
    let j = ti;
    while (j < arr.length && !SEP.test(arr[j])) j++;
    while (j < arr.length && SEP.test(arr[j])) j++;
    if (j < arr.length) {
      tail = arr.slice(j).join('');
      tw = 0; for (const ch of tail) tw += dispWidth(ch);
    }
  }
  const headMax = maxW - tw - 1;
  let head = '', hw = 0;
  for (const ch of arr) {
    const cw = dispWidth(ch);
    if (hw + cw > headMax) break;
    head += ch; hw += cw;
  }
  if (!head) return '…' + tail;
  return head + '…' + tail;
}
function fmtGB(bytes) {
  if (bytes == null) return '-';
  const gb = bytes / 1073741824;
  if (gb >= 100) return gb.toFixed(0) + ' GB';
  if (gb >= 10) return gb.toFixed(1) + ' GB';
  return gb.toFixed(2) + ' GB';
}
function fmtBytes(bytes) {
  if (bytes == null) return '-';
  const b = Number(bytes) || 0;
  if (b >= 1073741824) return (b / 1073741824).toFixed(2) + ' GB';
  if (b >= 1048576) return (b / 1048576).toFixed(1) + ' MB';
  if (b >= 1024) return (b / 1024).toFixed(0) + ' KB';
  return b + ' B';
}
function fmtTime(ts) {
  if (!ts) return '-';
  const d = new Date(ts * 1000), now = new Date();
  const sameDay = d.toDateString() === now.toDateString();
  const pad = n => String(n).padStart(2, '0');
  return sameDay ? `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}` : `${d.getMonth() + 1}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}
function fmtDur(sec) {
  if (sec == null || !isFinite(sec) || sec < 0) return '-';
  const s0 = Math.floor(sec);
  const h = Math.floor(s0 / 3600), m = Math.floor((s0 % 3600) / 60), s = s0 % 60;
  const pad = n => String(n).padStart(2, '0');
  return h > 0 ? `${h}:${pad(m)}:${pad(s)}` : `${m}:${pad(s)}`;
}
function ago(ts) {
  if (!ts) return '-';
  const s = Math.max(0, Math.floor(Date.now() / 1000 - ts));
  if (s < 5) return '刚刚';
  if (s < 60) return s + ' 秒前';
  if (s < 3600) return Math.floor(s / 60) + ' 分钟前';
  if (s < 86400) return Math.floor(s / 3600) + ' 小时前';
  return Math.floor(s / 86400) + ' 天前';
}

let toastTimer = null;
function toast(msg, kind) {
  const el = $('#toast');
  if (!el) return;
  el.textContent = msg;
  el.className = 'toast show' + (kind ? ' ' + kind : '');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.className = 'toast'; }, kind === 'err' ? 4500 : 2800);
}

async function api(path, opts = {}) {
  const headers = Object.assign({ 'Content-Type': 'application/json' }, opts.headers || {});
  const res = await fetch(path, {
    method: opts.method || 'GET',
    headers,
    body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
  });
  let data = null;
  try { data = await res.json(); } catch (e) {}
  if (!res.ok) throw new Error((data && data.error) || ('HTTP ' + res.status));
  return data;
}

/* ---------------- config ---------------- */
function setDirty(v) {
  dirty = v;
  const b = $('#btn-save');
  if (b) b.classList.toggle('dirty', v);
}
function markDirty() { if (CONFIG) setDirty(true); }

async function loadConfig() {
  const d = await api('/api/config');
  CONFIG = d.config;
  META = { admin_port: d.admin_port, version: d.version, allowed_cache_roots: d.allowed_cache_roots || [] };
  const ver = $('#ver');
  if (ver) ver.textContent = d.version || '-';
  if (PAGE.onConfig) PAGE.onConfig(CONFIG, META);
  setDirty(false);
}

async function saveConfig() {
  if (!PAGE.collect) return;
  let patch;
  try { patch = PAGE.collect(); } catch (e) { toast(e.message, 'err'); return; }
  if (!patch || !Object.keys(patch).length) { toast('没有需要保存的修改'); return; }
  const btn = $('#btn-save');
  if (btn) btn.disabled = true;
  try {
    // 各页面只提交自己负责的部分，后端会把未提交的部分沿用当前配置
    const d = await api('/api/config', { method: 'PUT', body: { config: patch } });
    CONFIG = d.config;
    if (PAGE.onConfig) PAGE.onConfig(CONFIG, META);
    setDirty(false);
    toast('配置已保存并生效', 'ok');
    await loadOverview();
  } catch (e) {
    toast(e.message, 'err');
  } finally {
    if (btn) btn.disabled = false;
  }
}

/* ---------------- overview / topbar ---------------- */
function setHealth(ok, text) {
  const pill = $('#health-pill');
  if (!pill) return;
  pill.className = 'pill ' + (ok ? 'ok' : 'bad');
  pill.textContent = text || (ok ? '运行中' : '连接失败');
}
function renderTopbar(d) {
  const localIps = d.local_ips || [];
  const ipEl = $('#local-ip');
  if (ipEl) {
    ipEl.textContent = '本机 IP: ' + (localIps.join(' / ') || '-');
    ipEl.title = localIps.length ? '本机局域网 IP：' + localIps.join('、') : '未获取到本机 IP';
  }
  const listeners = d.listeners || [];
  const anyBad = listeners.some(l => !l.ok);
  if (!listeners.length) setHealth(false, '未配置监听');
  else setHealth(!anyBad, anyBad ? '部分端口异常' : '运行中');
}

async function loadOverview() {
  try {
    const d = await api('/api/overview');
    renderTopbar(d);
    if (PAGE.onOverview) PAGE.onOverview(d);
  } catch (e) {
    setHealth(false, '连接失败');
  }
}

/* ---------------- page init ---------------- */
function initPage(page) {
  PAGE = Object.assign(PAGE, page || {});
  document.addEventListener('click', (e) => {
    if (e.target.closest('#btn-save')) { saveConfig(); return; }
    if (e.target.closest('#btn-reload')) {
      if (dirty && !confirm('放弃未保存的修改并重新读取配置？')) return;
      loadConfig().then(async () => {
        toast('已重新读取配置');
        await loadOverview();
      }).catch(err => toast(err.message, 'err'));
      return;
    }
  });
  document.addEventListener('input', (e) => { if (e.target.closest('[data-dirty]')) markDirty(); });
  document.addEventListener('change', (e) => { if (e.target.closest('[data-dirty]')) markDirty(); });
  window.addEventListener('beforeunload', (e) => {
    if (dirty) { e.preventDefault(); e.returnValue = ''; }
  });

  (async () => {
    try {
      await loadConfig();
    } catch (e) {
      setHealth(false, '连接失败');
      toast(e.message, 'err');
      return;
    }
    await loadOverview();
    if (overviewTimer) clearInterval(overviewTimer);
    overviewTimer = setInterval(() => {
      if (!document.hidden && CONFIG !== null) loadOverview();
    }, PAGE.pollMs || 1000);
  })();
}

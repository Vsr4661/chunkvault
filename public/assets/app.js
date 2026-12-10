import { ago, bytes, esc, icon, kindOf, renderPreview, until } from './common.js';

const $ = (sel, root = document) => root.querySelector(sel);
const TOKEN_KEY = 'chunkvault.token';

const state = {
  token: localStorage.getItem(TOKEN_KEY),
  user: null,
  config: null,
  files: [],
  stats: null,
  tab: 'files',
  search: '',
  sort: 'new',
  uploads: [],
  drawer: null, // { id, info }
};

// ------------------------------------------------------------------ plumbing

class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

async function api(path, init = {}) {
  const headers = { ...(init.headers ?? {}) };
  if (state.token) headers.authorization = `Bearer ${state.token}`;
  if (init.json !== undefined) {
    headers['content-type'] = 'application/json';
    init = { ...init, body: JSON.stringify(init.json) };
  }
  const res = await fetch(`/api${path}`, { ...init, headers });
  const body = await res.json().catch(() => ({}));
  if (res.status === 401 && state.token && !path.startsWith('/auth/')) {
    signOut('Your session expired. Please sign in again.');
  }
  if (!res.ok) throw new ApiError(res.status, body.error ?? res.statusText);
  return body;
}

/** Replaces an element's HTML only when it changed, so polling does not reset hover, focus or clicks. */
function setHtml(el, html) {
  if (el.__html === html) return;
  el.innerHTML = html;
  el.__html = html;
}

function toast(message, kind = 'info') {
  const el = document.createElement('div');
  el.className = `toast ${kind === 'error' ? 'error' : ''}`;
  el.textContent = message;
  $('#toasts').append(el);
  setTimeout(() => el.remove(), kind === 'error' ? 5000 : 2800);
}

const zoneColor = (() => {
  const known = new Map();
  return (zone) => {
    if (!known.has(zone)) known.set(zone, `var(--z${(known.size % 5) + 1})`);
    return known.get(zone);
  };
})();

// ---------------------------------------------------------------------- auth

function showAuth(mode = 'login', error = '') {
  $('#app').hidden = true;
  const auth = $('#auth');
  auth.hidden = false;
  const register = mode === 'register';
  const canRegister = state.config?.allowSignup !== false;
  auth.innerHTML = `
    <div class="auth">
      <form class="auth-card" id="auth-form" novalidate>
        <div class="brand"><span class="brand-mark">${icon('logo', 18)}</span>ChunkVault</div>
        <h1>${register ? 'Create your account' : 'Welcome back'}</h1>
        <p class="lead">${register ? 'Store files on a self-healing cluster. Every chunk is kept on 3 machines.' : 'Sign in to your distributed file store.'}</p>
        <label for="username">Username</label>
        <input type="text" id="username" autocomplete="username" required minlength="3" maxlength="32" autofocus>
        <label for="password">Password</label>
        <input type="password" id="password" autocomplete="${register ? 'new-password' : 'current-password'}" required minlength="8">
        ${register ? '<div class="hint">At least 8 characters. The first account on a new server becomes its admin.</div>' : ''}
        <div class="form-error" id="auth-error">${esc(error)}</div>
        <button class="btn primary" type="submit">${register ? 'Create account' : 'Sign in'}</button>
        ${canRegister || !register ? `<div class="auth-switch">${
          register
            ? 'Already have an account? <button type="button" data-mode="login">Sign in</button>'
            : canRegister ? 'New here? <button type="button" data-mode="register">Create an account</button>' : ''
        }</div>` : ''}
      </form>
    </div>`;
  $('#auth-form').addEventListener('submit', async (e) => {
    e.preventDefault();
    const btn = e.submitter ?? $('#auth-form button[type=submit]');
    btn.disabled = true;
    try {
      const reply = await api(`/auth/${register ? 'register' : 'login'}`, {
        method: 'POST',
        json: { username: $('#username').value.trim(), password: $('#password').value },
      });
      state.token = reply.token;
      localStorage.setItem(TOKEN_KEY, reply.token);
      state.user = reply.user;
      showApp();
      if (register) toast(reply.user.role === 'admin' ? 'Account created. You are the admin of this cluster.' : 'Account created.');
    } catch (err) {
      $('#auth-error').textContent = err.message;
      btn.disabled = false;
    }
  });
  auth.querySelectorAll('[data-mode]').forEach((b) => b.addEventListener('click', () => showAuth(b.dataset.mode)));
}

function signOut(message) {
  state.token = null;
  state.user = null;
  localStorage.removeItem(TOKEN_KEY);
  closeDrawer();
  showAuth('login', message ?? '');
}

// ----------------------------------------------------------------- app shell

function showApp() {
  $('#auth').hidden = true;
  $('#app').hidden = false;
  $('#brand-mark').innerHTML = icon('logo', 18);
  $('#upload-icon').innerHTML = icon('upload', 16);
  $('#search-icon').innerHTML = icon('search', 16);
  $('#drop-icon').innerHTML = icon('upload', 20);
  $('#rf').textContent = state.config.replication;
  renderUser();
  switchTab(location.hash === '#cluster' ? 'cluster' : 'files');
  refresh();
}

function renderUser() {
  const u = state.user;
  if (!u) return;
  const pct = u.quotaBytes ? Math.min(100, (u.usedBytes / u.quotaBytes) * 100) : 0;
  setHtml($('#user'), `
    <div class="usage" title="Storage used">
      <small>${bytes(u.usedBytes)} ${u.quotaBytes ? `of ${bytes(u.quotaBytes)}` : 'used · no limit'}</small>
      ${u.quotaBytes ? `<div class="bar"><i style="width:${pct.toFixed(1)}%"></i></div>` : ''}
    </div>
    <span class="avatar" title="${esc(u.username)}">${esc(u.username.slice(0, 2))}</span>
    <div class="hide-sm"><div style="font-weight:600;font-size:13px">${esc(u.username)}</div>
      ${u.role === 'admin' ? '<span class="badge accent">admin</span>' : '<span class="badge">member</span>'}</div>
    <button class="icon-btn" id="sign-out" title="Sign out">${icon('logout', 18)}</button>`);
}

function switchTab(tab) {
  state.tab = tab;
  history.replaceState(null, '', `#${tab}`);
  $('#tab-files').classList.toggle('active', tab === 'files');
  $('#tab-cluster').classList.toggle('active', tab === 'cluster');
  $('#view-files').hidden = tab !== 'files';
  $('#view-cluster').hidden = tab !== 'cluster';
  refresh();
}

// --------------------------------------------------------------------- files

function healthBadge(f) {
  const rf = state.config.replication;
  const cls = f.health === 'healthy' ? '' : f.health === 'unavailable' ? 'bad' : 'warn';
  const bars = Array.from({ length: rf }, (_, i) => `<i class="${i < f.minReplicas ? 'on' : ''}"></i>`).join('');
  const label = { healthy: 'Healthy', degraded: 'Degraded', 'under-replicated': 'Repairing', unavailable: 'Unavailable' }[f.health];
  const tip = {
    healthy: `Every chunk has ${rf} copies`,
    degraded: 'As many copies as the live nodes allow; full replication returns when nodes come back',
    'under-replicated': 'Some chunks are missing copies; the cluster is re-replicating them',
    unavailable: 'Some chunk has no live copy',
  }[f.health];
  return `<span title="${tip}"><span class="replicas ${cls}">${bars}</span><span class="badge ${cls || 'ok'}">${label}</span></span>`;
}

function renderFiles() {
  const q = state.search.toLowerCase();
  let list = state.files.filter((f) => f.name.toLowerCase().includes(q));
  const sorters = {
    new: (a, b) => b.createdAt.localeCompare(a.createdAt),
    old: (a, b) => a.createdAt.localeCompare(b.createdAt),
    name: (a, b) => a.name.localeCompare(b.name),
    big: (a, b) => b.size - a.size,
  };
  list = [...list].sort(sorters[state.sort]);
  $('#file-count').textContent = state.files.length ? `${list.length} of ${state.files.length} files` : '';
  const admin = state.user?.role === 'admin';

  if (!state.files.length) {
    return setHtml($('#files'), `
      <div class="empty">
        <div class="art">${icon('upload', 28)}</div>
        <h3>No files yet</h3>
        <p>Drag files anywhere on this page, or use the Upload button.<br>They will be split into chunks and replicated across the cluster.</p>
      </div>`);
  }
  if (!list.length) return setHtml($('#files'), `<div class="empty"><h3>No matches</h3><p>No file name contains “${esc(state.search)}”.</p></div>`);

  setHtml($('#files'), `
    <table class="file-table">
      <thead><tr>
        <th>Name</th><th class="hide-sm">Size</th><th>Replication</th><th class="hide-sm">Uploaded</th>${admin ? '<th class="hide-sm">Owner</th>' : ''}<th></th>
      </tr></thead>
      <tbody>${list.map((f) => {
        const kind = kindOf(f.mime, f.name);
        return `<tr data-open="${f.id}">
          <td><div class="file-name"><span class="file-icon ${kind}">${icon(kind, 18)}</span><span title="${esc(f.name)}">${esc(f.name)}</span>
            ${f.shares ? `<span class="badge accent" title="Shared by link">${icon('link', 11)} ${f.shares}</span>` : ''}</div></td>
          <td class="num hide-sm">${bytes(f.size)}</td>
          <td>${healthBadge(f)}</td>
          <td class="num hide-sm" title="${esc(new Date(f.createdAt).toLocaleString())}">${ago(f.createdAt)}</td>
          ${admin ? `<td class="num hide-sm">${esc(f.owner || '—')}</td>` : ''}
          <td><div class="row-actions">
            <button class="icon-btn" data-action="share" data-id="${f.id}" title="Share">${icon('share', 17)}</button>
            <button class="icon-btn" data-action="download" data-id="${f.id}" title="Download">${icon('download', 17)}</button>
            <button class="icon-btn danger" data-action="delete" data-id="${f.id}" title="Delete">${icon('trash', 17)}</button>
          </div></td>
        </tr>`;
      }).join('')}</tbody>
    </table>`);
}

async function loadFiles() {
  state.files = await api('/files');
  renderFiles();
}

async function downloadFile(id) {
  const { url } = await api(`/files/${id}/link`);
  const a = document.createElement('a');
  a.href = url;
  a.download = '';
  document.body.append(a);
  a.click();
  a.remove();
}

async function deleteFile(id) {
  const f = state.files.find((x) => x.id === id);
  if (!confirm(`Delete "${f?.name ?? 'this file'}"? Its chunks will be removed from every node.`)) return;
  await api(`/files/${id}`, { method: 'DELETE' });
  if (state.drawer?.id === id) closeDrawer();
  toast('File deleted');
  await Promise.all([loadFiles(), loadMe()]);
}

// ------------------------------------------------------------------- uploads

function renderUploads() {
  const box = $('#uploads');
  box.hidden = state.uploads.length === 0;
  const active = state.uploads.filter((u) => u.status === 'uploading' || u.status === 'storing').length;
  setHtml(box, `
    <header>${active ? `Uploading ${active} file${active > 1 ? 's' : ''}` : 'Uploads complete'}<span class="spacer"></span>
      ${active ? '' : `<button class="icon-btn" id="clear-uploads" title="Close">${icon('x', 16)}</button>`}</header>
    ${state.uploads.map((u) => {
      const pct = u.size ? Math.round((u.loaded / u.size) * 100) : 100;
      const label = {
        queued: 'Waiting…',
        uploading: `${pct}% · ${bytes(u.loaded)} of ${bytes(u.size)}`,
        storing: 'Replicating chunks across the cluster…',
        done: u.note,
        failed: u.note,
      }[u.status];
      return `<div class="upload-item ${u.status}">
        <div class="top"><span title="${esc(u.name)}">${esc(u.name)}</span><span class="num">${bytes(u.size)}</span></div>
        <div class="progress"><i style="width:${u.status === 'done' || u.status === 'failed' ? 100 : pct}%"></i></div>
        <small>${esc(label)}</small>
      </div>`;
    }).join('')}`);
}

let uploading = false;
function queueUploads(fileList) {
  for (const file of fileList) state.uploads.push({ file, name: file.name, size: file.size, loaded: 0, status: 'queued', note: '' });
  renderUploads();
  if (!uploading) runUploads();
}

async function runUploads() {
  uploading = true;
  let item;
  while ((item = state.uploads.find((u) => u.status === 'queued'))) {
    item.status = 'uploading';
    renderUploads();
    try {
      const meta = await sendFile(item);
      item.status = 'done';
      item.note = meta.dedupedChunks
        ? `Stored as ${meta.chunks.length} chunks · ${meta.dedupedChunks} already in the cluster`
        : `Stored as ${meta.chunks.length} chunk${meta.chunks.length === 1 ? '' : 's'} × ${state.config.replication} copies`;
    } catch (err) {
      item.status = 'failed';
      item.note = err.message;
      toast(`Upload of ${item.name} failed: ${err.message}`, 'error');
    }
    renderUploads();
    loadFiles();
    loadMe();
  }
  uploading = false;
}

function sendFile(item) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open('POST', `/api/upload?name=${encodeURIComponent(item.name)}`);
    xhr.setRequestHeader('authorization', `Bearer ${state.token}`);
    xhr.upload.onprogress = (e) => {
      item.loaded = e.loaded;
      if (e.loaded >= item.size) item.status = 'storing';
      renderUploads();
    };
    xhr.onload = () => {
      let body = {};
      try {
        body = JSON.parse(xhr.responseText);
      } catch {}
      if (xhr.status >= 200 && xhr.status < 300) resolve(body);
      else reject(new Error(body.error ?? `HTTP ${xhr.status}`));
    };
    xhr.onerror = () => reject(new Error('network error'));
    xhr.send(item.file);
  });
}

// -------------------------------------------------------------------- drawer

function closeDrawer() {
  state.drawer = null;
  $('#drawer-root').innerHTML = '';
}

async function openFile(id, focus) {
  let info;
  let link;
  try {
    [info, link] = await Promise.all([api(`/files/${id}`), api(`/files/${id}/link`)]);
  } catch (err) {
    return toast(err.message, 'error');
  }
  if (!state.stats) state.stats = await api('/stats').catch(() => null);
  state.drawer = { id, info };
  const kind = kindOf(info.mime, info.name);
  const summary = state.files.find((f) => f.id === id);
  $('#drawer-root').innerHTML = `
    <div class="modal-backdrop" id="backdrop">
      <aside class="drawer" role="dialog" aria-label="${esc(info.name)}">
        <div class="drawer-head">
          <span class="file-icon ${kind}">${icon(kind, 18)}</span>
          <div style="min-width:0"><h3 title="${esc(info.name)}">${esc(info.name)}</h3>
            <div class="meta">${bytes(info.size)} · uploaded ${ago(info.createdAt)}</div></div>
          <span class="spacer"></span>
          <button class="btn small" data-action="download" data-id="${id}">${icon('download', 15)} Download</button>
          <button class="icon-btn danger" data-action="delete" data-id="${id}" title="Delete">${icon('trash', 17)}</button>
          <button class="icon-btn" id="close-drawer" title="Close">${icon('x', 18)}</button>
        </div>
        <div class="drawer-body">
          <div class="preview" id="preview"></div>

          <div class="section-title">${icon('link', 14)} Share links</div>
          <div class="share-create">
            <select id="share-expiry" aria-label="Link expiry">
              <option value="1">Expires in 1 hour</option>
              <option value="24" selected>Expires in 24 hours</option>
              <option value="168">Expires in 7 days</option>
              <option value="">Never expires</option>
            </select>
            <button class="btn primary small" id="create-share">${icon('link', 14)} Create link</button>
          </div>
          <div id="share-list"></div>

          <div class="section-title">${icon('server', 14)} Where the chunks live</div>
          <div id="chunk-map"></div>

          <div class="section-title">Details</div>
          <dl class="kv">
            <dt>Health</dt><dd>${summary ? healthBadge(summary) : ''}</dd>
            <dt>Type</dt><dd>${esc(info.mime)}</dd>
            <dt>Size</dt><dd>${bytes(info.size)} (${info.size.toLocaleString()} bytes)</dd>
            <dt>Chunks</dt><dd>${info.chunks.length} × up to ${bytes(state.config.chunkSize)}</dd>
            <dt>Owner</dt><dd>${esc(info.owner || '—')}</dd>
            <dt>File id</dt><dd><code>${esc(info.id)}</code></dd>
            <dt>First chunk</dt><dd><code title="SHA-256 of the chunk's bytes, which is also its id">${esc(info.chunks[0] ?? '—')}</code></dd>
          </dl>
        </div>
      </aside>
    </div>`;
  renderChunkMap();
  renderPreview($('#preview'), info, link.url).catch(() => ($('#preview').innerHTML = '<div class="none">Preview failed to load.</div>'));
  loadShares();
  if (focus === 'share') $('#share-expiry').focus();
}

function renderChunkMap() {
  const el = $('#chunk-map');
  if (!el || !state.drawer) return;
  const { info } = state.drawer;
  const nodes = state.stats?.nodes ?? [];
  if (!info.chunks.length) return setHtml(el, '<p class="hint">This file is empty, so it has no chunks.</p>');
  const shown = info.locations.slice(0, 40);
  const zones = [...new Set(nodes.map((n) => n.zone))];
  setHtml(el, `
    <div class="chunk-map"><table>
      <thead><tr><th></th>${nodes.map((n) => `<th title="${esc(n.id)} · ${esc(n.zone)} · ${n.alive ? 'alive' : 'dead'}" style="--zc:${zoneColor(n.zone)};${n.alive ? '' : 'opacity:.4'}">${esc(n.id.replace('node-', 'n'))}<span class="zone-tag"></span></th>`).join('')}</tr></thead>
      <tbody>${shown.map((loc, i) => `<tr><th class="row" title="${esc(loc.id)}">#${i}</th>${nodes.map((n) => {
        const has = loc.nodes.some((x) => x.id === n.id);
        return `<td class="${has ? 'has' : ''}" style="--zc:${zoneColor(n.zone)}" title="chunk #${i} ${has ? 'is on' : 'is not on'} ${esc(n.id)}"></td>`;
      }).join('')}</tr>`).join('')}</tbody>
    </table></div>
    ${info.locations.length > shown.length ? `<p class="hint">Showing the first ${shown.length} of ${info.locations.length} chunks.</p>` : ''}
    <div class="legend">${zones.map((z) => `<span style="--zc:${zoneColor(z)}"><i></i>${esc(z)}</span>`).join('')}<span>Each row is a chunk; a filled cell means that node holds a copy. This map updates live.</span></div>`);
}

async function loadShares() {
  const el = $('#share-list');
  if (!el || !state.drawer) return;
  const shares = await api(`/files/${state.drawer.id}/shares`);
  if (!shares.length) return setHtml(el, '<p class="hint">No active links. Anyone with a link can view and download this file without an account.</p>');
  setHtml(el, shares.map((s) => `
    <div class="share-row">
      <input type="text" readonly value="${esc(location.origin + s.path)}" aria-label="Share link">
      <small>${until(s.expiresAt)} · ${s.downloads} download${s.downloads === 1 ? '' : 's'}</small>
      <button class="icon-btn" data-action="copy" data-url="${esc(location.origin + s.path)}" title="Copy link">${icon('copy', 16)}</button>
      <button class="icon-btn danger" data-action="revoke" data-token="${esc(s.token)}" title="Revoke link">${icon('x', 16)}</button>
    </div>`).join(''));
}

async function createShare() {
  const hours = $('#share-expiry').value;
  const share = await api(`/files/${state.drawer.id}/shares`, { method: 'POST', json: { expiresInHours: hours ? Number(hours) : null } });
  await copy(location.origin + share.path);
  await Promise.all([loadShares(), loadFiles()]);
}

async function copy(text) {
  try {
    await navigator.clipboard.writeText(text);
    toast('Link copied to clipboard');
  } catch {
    toast('Link created. Copy it from the list.');
  }
}

// ------------------------------------------------------------------- cluster

function renderCluster() {
  const s = state.stats;
  if (!s) return;
  const alive = s.nodes.filter((n) => n.alive).length;
  const healthy = Math.max(s.chunks - s.underReplicated - s.lost, 0);
  const pct = (n) => (s.chunks ? (n / s.chunks) * 100 : 0);
  const overhead = s.logicalBytes ? (s.storedBytes / s.logicalBytes).toFixed(2) : '—';
  const up = Math.floor(s.uptimeMs / 1000);
  const uptime = up < 3600 ? `${Math.floor(up / 60)}m ${up % 60}s` : `${Math.floor(up / 3600)}h ${Math.floor((up % 3600) / 60)}m`;

  setHtml($('#stats'), `
    <div class="card stat"><div class="label">${icon('server', 14)} Nodes alive</div><div class="value">${alive}<small> / ${s.nodes.length}</small></div></div>
    <div class="card stat"><div class="label">${icon('folder', 14)} Files</div><div class="value">${s.files}<small> · ${s.users} user${s.users === 1 ? '' : 's'}</small></div></div>
    <div class="card stat"><div class="label">${icon('file', 14)} Data stored</div><div class="value">${bytes(s.logicalBytes)}</div></div>
    <div class="card stat"><div class="label">${icon('archive', 14)} On disk</div><div class="value">${bytes(s.storedBytes)}<small> · ${overhead}×</small></div></div>
    <div class="card stat"><div class="label">${icon('zap', 14)} Chunks repaired</div><div class="value">${s.repairs}<small> · up ${uptime}</small></div></div>
    <div class="card stat" style="grid-column: span 2; min-width: 0">
      <div class="label">${icon('heart', 14)} Chunk health</div>
      <div class="value">${s.chunks}<small> chunks · ${s.underReplicated} repairing · ${s.lost} unavailable</small></div>
      <div class="health-bar" title="healthy / repairing / unavailable">
        <i style="width:${pct(healthy)}%;background:var(--ok)"></i><i style="width:${pct(s.underReplicated)}%;background:var(--warn)"></i><i style="width:${pct(s.lost)}%;background:var(--bad)"></i>
      </div>
    </div>`);

  const admin = state.user?.role === 'admin';
  const maxBytes = Math.max(1, ...s.nodes.map((n) => n.bytes));
  const byZone = new Map();
  for (const n of s.nodes) byZone.set(n.zone, [...(byZone.get(n.zone) ?? []), n]);
  setHtml($('#zones'), s.nodes.length ? [...byZone].map(([zone, nodes]) => `
    <div class="card zone" style="--zc:${zoneColor(zone)}">
      <div class="zone-head"><i></i>${esc(zone)} <small>${nodes.filter((n) => n.alive).length}/${nodes.length} alive</small></div>
      <div class="nodes">${nodes.map((n) => `
        <div class="node ${n.alive ? '' : 'dead'}">
          <div class="node-top"><span class="srv">${icon('server', 17)}</span><div><b>${esc(n.id)}</b><br><span class="badge ${n.alive ? 'ok' : 'bad'}">${n.alive ? 'alive' : 'dead'}</span></div><span class="pulse"></span></div>
          <div class="meter"><i style="width:${((n.bytes / maxBytes) * 100).toFixed(1)}%"></i></div>
          <div class="facts"><span>${n.chunks} chunks</span><span>${bytes(n.bytes)}</span></div>
          ${admin ? `<button class="btn small ${n.alive ? 'danger' : ''}" data-action="${n.alive ? 'crash' : 'recover'}" data-node="${esc(n.id)}">${icon('power', 14)} ${n.alive ? 'Simulate crash' : 'Recover'}</button>` : ''}
        </div>`).join('')}</div>
    </div>`).join('') : '<div class="card empty"><h3>No storage nodes yet</h3><p>Start some with <code>npm run cluster</code>.</p></div>');

  setHtml($('#events'), s.events.length ? s.events.map((e) => `
    <div class="event ${e.level}"><time>${new Date(e.time).toLocaleTimeString()}</time><span class="lvl"></span><span>${esc(e.msg)}</span></div>`).join('')
    : '<div class="empty"><p>No events yet.</p></div>');
}

function renderClusterDot() {
  const s = state.stats;
  if (!s) return;
  const dot = $('#cluster-dot');
  const dead = s.nodes.some((n) => !n.alive);
  dot.className = `dot ${s.lost ? 'bad' : dead || s.underReplicated ? 'warn' : ''}`;
  dot.title = s.lost ? 'Some data is unavailable' : dead ? 'A node is down' : 'All nodes healthy';
}

async function loadStats() {
  state.stats = await api('/stats');
  renderClusterDot();
  if (state.tab === 'cluster') renderCluster();
}

async function loadMe() {
  state.user = await api('/auth/me');
  renderUser();
}

async function setNode(id, down) {
  await api(`/nodes/${encodeURIComponent(id)}/fail`, { method: 'POST', json: { down } });
  toast(down ? `${id} crashed. Watch it get marked dead and its chunks re-replicated.` : `${id} is recovering`);
  loadStats();
}

// ------------------------------------------------------------------- polling

let refreshing = false;
async function refresh() {
  if (!state.token || refreshing) return;
  refreshing = true;
  try {
    const jobs = [loadStats()];
    if (state.tab === 'files') jobs.push(loadFiles());
    if (state.drawer) {
      jobs.push(api(`/files/${state.drawer.id}`).then((info) => {
        if (state.drawer?.id === info.id) {
          state.drawer.info = info;
          renderChunkMap();
        }
      }));
    }
    await Promise.all(jobs);
  } catch (err) {
    if (err.status !== 401) console.warn(err);
  } finally {
    refreshing = false;
  }
}
setInterval(() => document.visibilityState === 'visible' && refresh(), 2000);

// -------------------------------------------------------------------- events

document.addEventListener('click', async (e) => {
  const t = e.target.closest('button, [data-open], #backdrop');
  if (!t) return;
  try {
    if (t.id === 'backdrop' && e.target === t) return closeDrawer();
    if (t.id === 'close-drawer') return closeDrawer();
    if (t.id === 'sign-out') return signOut();
    if (t.id === 'clear-uploads') {
      state.uploads = [];
      return renderUploads();
    }
    if (t.id === 'create-share') return await createShare();
    if (t.dataset.tab) return switchTab(t.dataset.tab);
    const action = t.dataset.action;
    if (action === 'download') return await downloadFile(t.dataset.id);
    if (action === 'delete') return await deleteFile(t.dataset.id);
    if (action === 'share') return await openFile(t.dataset.id, 'share');
    if (action === 'copy') return await copy(t.dataset.url);
    if (action === 'revoke') {
      await api(`/shares/${encodeURIComponent(t.dataset.token)}`, { method: 'DELETE' });
      toast('Link revoked');
      return await Promise.all([loadShares(), loadFiles()]);
    }
    if (action === 'crash' || action === 'recover') {
      t.disabled = true;
      return await setNode(t.dataset.node, action === 'crash');
    }
    if (t.dataset.open && !e.target.closest('button')) return await openFile(t.dataset.open);
  } catch (err) {
    toast(err.message, 'error');
  }
});

document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape' && state.drawer) closeDrawer();
  if (e.key === '/' && document.activeElement?.tagName !== 'INPUT' && state.tab === 'files' && !$('#app').hidden) {
    e.preventDefault();
    $('#search').focus();
  }
});

$('#file-input').addEventListener('change', (e) => {
  queueUploads([...e.target.files]);
  e.target.value = '';
});
$('#search').addEventListener('input', (e) => {
  state.search = e.target.value;
  renderFiles();
});
$('#sort').addEventListener('change', (e) => {
  state.sort = e.target.value;
  renderFiles();
});

let dragDepth = 0;
const draggingFiles = (e) => [...(e.dataTransfer?.types ?? [])].includes('Files') && !$('#app').hidden;
window.addEventListener('dragenter', (e) => {
  if (!draggingFiles(e)) return;
  dragDepth++;
  $('#drop-overlay').hidden = false;
});
window.addEventListener('dragleave', (e) => {
  if (!draggingFiles(e)) return;
  if (--dragDepth <= 0) $('#drop-overlay').hidden = true;
});
window.addEventListener('dragover', (e) => draggingFiles(e) && e.preventDefault());
window.addEventListener('drop', (e) => {
  if (!draggingFiles(e)) return;
  e.preventDefault();
  dragDepth = 0;
  $('#drop-overlay').hidden = true;
  if (state.tab !== 'files') switchTab('files');
  queueUploads([...e.dataTransfer.files]);
});

// ---------------------------------------------------------------------- boot

(async function boot() {
  try {
    state.config = await api('/config');
  } catch {
    document.body.innerHTML = '<div class="auth"><div class="auth-card"><h1>Cannot reach the server</h1><p class="lead">Is the cluster running? Try <code>npm run cluster</code>.</p></div></div>';
    return;
  }
  if (!state.token) return showAuth('login');
  try {
    state.user = await api('/auth/me');
    showApp();
  } catch {
    signOut();
  }
})();

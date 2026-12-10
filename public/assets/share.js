import { ago, bytes, esc, icon, kindOf, renderPreview, until } from './common.js';

const token = location.pathname.split('/').pop();
const root = document.getElementById('share');
document.getElementById('mark').innerHTML = icon('logo', 18);

(async () => {
  const res = await fetch(`/api/public/shares/${encodeURIComponent(token)}`);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    root.innerHTML = `<div class="empty"><div class="art">${icon('lock', 28)}</div><h3>${res.status === 410 ? 'This link has expired' : 'Link not found'}</h3><p>${esc(body.error ?? 'Ask the owner for a new link.')}</p></div>`;
    document.title = 'Link unavailable · ChunkVault';
    return;
  }
  const file = body;
  const kind = kindOf(file.mime, file.name);
  const src = `/api/public/shares/${encodeURIComponent(token)}/download`;
  document.title = `${file.name} · ChunkVault`;
  root.innerHTML = `
    <div class="head">
      <span class="file-icon ${kind}">${icon(kind, 20)}</span>
      <div><h1>${esc(file.name)}</h1><p>${bytes(file.size)} · shared by ${esc(file.owner || 'the admin')} · uploaded ${ago(file.createdAt)} · ${until(file.expiresAt)}</p></div>
      <a class="btn primary" href="${esc(src)}" download>${icon('download', 16)} Download</a>
    </div>
    <div class="preview" id="preview"></div>`;
  renderPreview(document.getElementById('preview'), file, src).catch(() => {});
})();

// Helpers shared by the app and the public share page.

export const esc = (s) =>
  String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);

export function bytes(n) {
  if (n < 1024) return `${n} B`;
  const units = ['KB', 'MB', 'GB', 'TB'];
  let i = -1;
  do {
    n /= 1024;
    i++;
  } while (n >= 1024 && i < units.length - 1);
  return `${n.toFixed(n < 10 ? 1 : 0)} ${units[i]}`;
}

export function ago(iso) {
  const s = Math.round((Date.now() - Date.parse(iso)) / 1000);
  if (s < 60) return 'just now';
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  if (s < 86400 * 30) return `${Math.floor(s / 86400)} d ago`;
  return new Date(iso).toLocaleDateString();
}

export function until(iso) {
  if (!iso) return 'never expires';
  const s = Math.round((Date.parse(iso) - Date.now()) / 1000);
  if (s <= 0) return 'expired';
  if (s < 3600) return `expires in ${Math.ceil(s / 60)} min`;
  if (s < 86400) return `expires in ${Math.round(s / 3600)} h`;
  return `expires in ${Math.round(s / 86400)} d`;
}

const path = (d) => `<path d="${d}"/>`;
const svg = (inner, size = 18) =>
  `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${inner}</svg>`;

const ICONS = {
  logo: path('M4 7l8-4 8 4-8 4-8-4z') + path('M4 12l8 4 8-4') + path('M4 17l8 4 8-4'),
  file: path('M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z') + path('M14 3v5h5'),
  image: '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="9" cy="9" r="2"/>' + path('M21 15l-5-5L5 21'),
  video: '<rect x="2" y="6" width="14" height="12" rx="2"/>' + path('M22 8l-6 4 6 4V8z'),
  audio: path('M9 18V5l12-2v13') + '<circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/>',
  pdf: path('M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z') + path('M14 3v5h5') + path('M9 13h6M9 17h4'),
  archive: '<rect x="3" y="4" width="18" height="4" rx="1"/>' + path('M5 8v11a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8') + path('M10 12h4'),
  code: path('M16 18l6-6-6-6') + path('M8 6l-6 6 6 6'),
  upload: path('M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4') + path('M17 8l-5-5-5 5') + path('M12 3v12'),
  download: path('M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4') + path('M7 10l5 5 5-5') + path('M12 15V3'),
  share: '<circle cx="18" cy="5" r="3"/><circle cx="6" cy="12" r="3"/><circle cx="18" cy="19" r="3"/>' + path('M8.6 13.5l6.8 4M15.4 6.5l-6.8 4'),
  trash: path('M3 6h18') + path('M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2') + path('M19 6l-1 14a2 2 0 0 1-2 2H8a2 2 0 0 1-2-2L5 6'),
  eye: path('M1 12s4-8 11-8 11 8 11 8-4 8-11 8S1 12 1 12z') + '<circle cx="12" cy="12" r="3"/>',
  x: path('M18 6L6 18M6 6l12 12'),
  copy: '<rect x="9" y="9" width="13" height="13" rx="2"/>' + path('M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1'),
  server: '<rect x="2" y="3" width="20" height="8" rx="2"/><rect x="2" y="13" width="20" height="8" rx="2"/>' + path('M6 7h.01M6 17h.01'),
  logout: path('M9 21H5a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h4') + path('M16 17l5-5-5-5') + path('M21 12H9'),
  search: '<circle cx="11" cy="11" r="7"/>' + path('M21 21l-4.3-4.3'),
  folder: path('M22 19a2 2 0 0 1-2 2H4a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h5l2 3h9a2 2 0 0 1 2 2z'),
  zap: path('M13 2L3 14h9l-1 8 10-12h-9l1-8z'),
  heart: path('M22 12h-4l-3 9L9 3l-3 9H2'),
  lock: '<rect x="3" y="11" width="18" height="11" rx="2"/>' + path('M7 11V7a5 5 0 0 1 10 0v4'),
  link: path('M10 13a5 5 0 0 0 7.5.5l3-3a5 5 0 0 0-7-7l-1.7 1.7') + path('M14 11a5 5 0 0 0-7.5-.5l-3 3a5 5 0 0 0 7 7l1.7-1.7'),
  power: path('M18.4 6.6a9 9 0 1 1-12.8 0') + path('M12 2v10'),
};

export function icon(name, size) {
  return svg(ICONS[name] ?? ICONS.file, size);
}

export function kindOf(mime, name = '') {
  if (mime.startsWith('image/')) return 'image';
  if (mime.startsWith('video/')) return 'video';
  if (mime.startsWith('audio/')) return 'audio';
  if (mime === 'application/pdf') return 'pdf';
  if (/zip|gzip|tar|x-7z|rar/.test(mime)) return 'archive';
  if (/\.(js|ts|py|java|c|cpp|go|rs|sh|json|ya?ml|html|css)$/i.test(name)) return 'code';
  return 'file';
}

/** Renders a preview for a file served at `src` (which accepts ?inline). */
export async function renderPreview(el, file, src) {
  const kind = kindOf(file.mime, file.name);
  const inline = src + (src.includes('?') ? '&' : '?') + 'inline=1';
  if (kind === 'image' && file.mime !== 'image/svg+xml') {
    el.innerHTML = `<img alt="${esc(file.name)}" src="${esc(inline)}">`;
  } else if (kind === 'video') {
    el.innerHTML = `<video controls preload="metadata" src="${esc(inline)}"></video>`;
  } else if (kind === 'audio') {
    el.innerHTML = `<audio controls preload="metadata" src="${esc(inline)}"></audio>`;
  } else if (kind === 'pdf') {
    el.innerHTML = `<iframe title="${esc(file.name)}" src="${esc(inline)}"></iframe>`;
  } else if ((file.mime.startsWith('text/') || file.mime === 'application/json') && file.size > 0) {
    el.innerHTML = '<div class="none">Loading preview…</div>';
    const limit = Math.min(file.size, 256 * 1024) - 1;
    const res = await fetch(inline, { headers: { range: `bytes=0-${limit}` } });
    const text = await res.text();
    el.innerHTML = `<pre>${esc(text)}${file.size > limit + 1 ? '\n\n… (preview truncated)' : ''}</pre>`;
  } else {
    el.innerHTML = `<div class="none">${icon(kind, 40)}<br><br>No preview for this file type.</div>`;
  }
}

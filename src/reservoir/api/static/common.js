// Shared helpers for the chat UI and dashboard.
// If the gateway requires RESERVOIR_API_TOKEN, you are asked once and it is kept in localStorage.
async function api(path, opts = {}) {
  const headers = Object.assign({}, opts.headers || {});
  const tok = localStorage.getItem('reservoirToken');
  if (tok) headers['Authorization'] = 'Bearer ' + tok;
  const r = await fetch(path, Object.assign({}, opts, {headers}));
  if (r.status === 401) {
    const t = prompt('This gateway requires an API token (RESERVOIR_API_TOKEN):');
    if (t) { localStorage.setItem('reservoirToken', t.trim()); return api(path, opts); }
  }
  return r;
}

// Parse an SSE response body into JSON payloads.
async function* sseEvents(response) {
  const reader = response.body.getReader();
  const dec = new TextDecoder();
  let buf = '';
  while (true) {
    const {value, done} = await reader.read();
    if (done) break;
    buf += dec.decode(value, {stream: true});
    let idx;
    while ((idx = buf.indexOf('\n\n')) >= 0) {
      const block = buf.slice(0, idx); buf = buf.slice(idx + 2);
      for (const line of block.split('\n')) {
        if (!line.startsWith('data: ')) continue;
        const payload = line.slice(6);
        if (payload === '[DONE]') return;
        try { yield JSON.parse(payload); } catch (_) {}
      }
    }
  }
}

function fmtAgo(iso) {
  if (!iso) return '–';
  const s = Math.round((Date.now() - new Date(iso).getTime()) / 1000);
  if (s < 60) return `${s}s ago`;
  if (s < 3600) return `${Math.round(s / 60)}m ago`;
  if (s < 86400) return `${Math.round(s / 3600)}h ago`;
  return `${Math.round(s / 86400)}d ago`;
}
function fmtDur(sec) {
  if (!sec || sec <= 0) return '';
  const h = Math.floor(sec / 3600), m = Math.floor((sec % 3600) / 60), s = sec % 60;
  return h ? `${h}h ${m}m` : m ? `${m}m ${s}s` : `${s}s`;
}
function esc(s) { return String(s ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c])); }

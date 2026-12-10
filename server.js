// Máy chủ chuyển tiếp cho Bỏ Rơi Online: phát file game và nối người chơi với chủ phòng qua WebSocket.
// Trận đấu vẫn do máy của chủ phòng tính; máy chủ chỉ chuyển gói tin.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
// tự tìm index.html: ưu tiên public/index.html, nếu bị để ngoài thư mục thì dùng ở cùng cấp với server.js
const CAND = [path.join(__dirname, 'public', 'index.html'), path.join(__dirname, 'index.html')];
const PAGE = CAND.find(p => fs.existsSync(p)) || CAND[0];

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    fs.readFile(PAGE, (err, data) => {
      if (err) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); return res.end('Thiếu file index.html. Hãy đặt nó trong thư mục public (public/index.html) rồi deploy lại.'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
    return;
  }
  if (url === '/chase.mp3') {
    const f = [path.join(__dirname, 'public', 'chase.mp3'), path.join(__dirname, 'chase.mp3')].find(p => fs.existsSync(p));
    if (f) {
      res.writeHead(200, { 'Content-Type': 'audio/mpeg', 'Content-Length': fs.statSync(f).size, 'Cache-Control': 'public, max-age=86400' });
      return fs.createReadStream(f).pipe(res);
    }
  }
  res.writeHead(404); res.end('Not found');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 1 << 20 });
const peers = new Map();   // id -> ws
const links = new Map();   // cid -> { a: ws, b: ws }
// danh sách phòng công khai: chủ phòng báo thông tin, người ở sảnh đăng ký xem
const watchers = new Set();
let rlTimer = null;
function pushRooms() {
  if (rlTimer) return;
  rlTimer = setTimeout(() => {
    rlTimer = null;
    const list = [];
    for (const w of peers.values()) if (w.room) list.push(w.room);
    list.sort((a, b) => b.t - a.t);
    const m = { k: 'rooms', list: list.slice(0, 30).map(({ t, ...r }) => r) };
    for (const w of watchers) put(w, m);
  }, 150);
}
// sảnh online: người chơi đi lại trong một bản đồ chung
const hub = new Map();   // ws -> {id,name,look,x,y,a}
let hubTimer = null, hubDirty = false, hubSeq = 0;
function hubTick() {
  if (!hub.size) { clearInterval(hubTimer); hubTimer = null; return; }
  if (!hubDirty) return;
  hubDirty = false;
  const l = [...hub.values()].map(h => [h.id, h.name, h.look, Math.round(h.x), Math.round(h.y), Math.round(h.a * 100) / 100]);
  const s = JSON.stringify({ k: 'hubs', l });
  for (const w of hub.keys()) if (w.readyState === 1) w.send(s);
}
function hubChange() { hubDirty = true; if (!hubTimer) hubTimer = setInterval(hubTick, 125); }
const cleanStr = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);
const rid = () => Math.random().toString(36).slice(2, 10);
const put = (ws, m) => { if (ws.readyState === 1) ws.send(JSON.stringify(m)); };

function dropLinks(ws) {
  for (const [cid, l] of links) {
    if (l.a === ws || l.b === ws) {
      links.delete(cid);
      put(l.a === ws ? l.b : l.a, { k: 'x', cid });
    }
  }
}

wss.on('connection', ws => {
  ws.alive = true; ws.id = null; ws.msgs = 0; ws.t0 = Date.now();
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    // giới hạn tốc độ để chống spam
    const now = Date.now();
    if (now - ws.t0 > 1000) { ws.t0 = now; ws.msgs = 0; }
    if (++ws.msgs > 200) return ws.close();
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    if (m.k === 'watch') { watchers.add(ws); const list = []; for (const w of peers.values()) if (w.room) list.push(w.room); list.sort((a, b) => b.t - a.t); put(ws, { k: 'rooms', list: list.slice(0, 30).map(({ t, ...r }) => r) }); return; }
    if (m.k === 'hub') {
      const name = cleanStr(m.name, 14) || 'Người chơi', look = Math.max(0, Math.min(5, Math.round(+m.look) || 0));
      let h = hub.get(ws);
      if (!h) { if (hub.size >= 60) return; h = { id: ++hubSeq, name, look, x: 750, y: 780, a: -1.57 }; hub.set(ws, h); watchers.add(ws); put(ws, { k: 'hub', you: h.id }); }
      else { h.name = name; h.look = look; }
      hubChange(); return;
    }
    if (m.k === 'chat') {
      const hh = hub.get(ws); if (!hh) return;
      const now2 = Date.now(); if (now2 - (ws.ct || 0) < 600) return; ws.ct = now2;
      const txt = cleanStr(m.t, 120); if (!txt) return;
      const out = JSON.stringify({ k: 'chat', n: hh.name, t: txt });
      for (const w of hub.keys()) if (w.readyState === 1) w.send(out);
      return;
    }
    if (m.k === 'hp') {
      const h = hub.get(ws); if (!h) return;
      const x = +m.x, y = +m.y, a = +m.a;
      if (Number.isFinite(x) && Number.isFinite(y)) { h.x = Math.max(0, Math.min(1500, x)); h.y = Math.max(0, Math.min(950, y)); h.a = Number.isFinite(a) ? Math.max(-7, Math.min(7, a)) : 0; hubChange(); }
      return;
    }
    if (m.k === 'room') {
      if (!ws.id) return;
      const i = m.info;
      if (!i || typeof i !== 'object') { if (ws.room) { ws.room = null; pushRooms(); } return; }
      const code = cleanStr(i.code, 5).toUpperCase();
      if (!/^[A-Z0-9]{5}$/.test(code) || ws.id !== 'boroi-onl1-' + code) return;
      const n = Math.max(0, Math.min(6, Math.round(+i.n) || 0));
      ws.room = { code, name: cleanStr(i.name, 20) || 'Chủ phòng', n, max: 6, st: i.st === 'play' ? 'play' : 'wait', t: ws.room ? ws.room.t : Date.now() };
      pushRooms(); return;
    }
    if (m.k === 'ping') { put(ws, { k: 'pong', n: m.n }); return; }
    if (m.k === 'reg') {                       // đăng ký một id (chủ phòng) hoặc nhận id ngẫu nhiên
      if (ws.id) return;
      let id = typeof m.id === 'string' && /^[\w-]{3,40}$/.test(m.id) ? m.id : 'g' + rid();
      if (peers.has(id)) return put(ws, { k: 'err', type: 'unavailable-id' });
      ws.id = id; peers.set(id, ws); put(ws, { k: 'open', id });
    } else if (m.k === 'c') {                  // nối tới chủ phòng
      const to = peers.get(m.to), cid = String(m.cid || '').slice(0, 20);
      if (!to || to === ws || !cid || links.has(cid)) return put(ws, { k: 'err', type: 'peer-unavailable', cid });
      links.set(cid, { a: ws, b: to });
      put(to, { k: 'c', cid }); put(ws, { k: 'o', cid });
    } else if (m.k === 'd' || m.k === 'x') {
      const l = links.get(m.cid); if (!l) return;
      const other = l.a === ws ? l.b : l.b === ws ? l.a : null; if (!other) return;
      if (m.k === 'x') links.delete(m.cid);
      put(other, m.k === 'd' ? { k: 'd', cid: m.cid, d: m.d } : { k: 'x', cid: m.cid });
    }
  });
  ws.on('close', () => { watchers.delete(ws); if (hub.delete(ws)) hubChange(); if (ws.room) { ws.room = null; pushRooms(); } dropLinks(ws); if (ws.id && peers.get(ws.id) === ws) peers.delete(ws.id); });
  ws.on('error', () => {});
});

// ngắt kết nối đã chết, đồng thời giữ kết nối sống qua proxy của Render
setInterval(() => {
  for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} }
}, 25000);

server.listen(PORT, () => console.log('Bỏ Rơi Online chạy ở cổng ' + PORT));

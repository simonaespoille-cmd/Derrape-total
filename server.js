// Derrape Total 3D — servidor para Render.com (u otro host Node).
// Sirve el juego (carpeta public/) y un relé de salas por WebSocket en /ws para el modo online.
// Sin dependencias: sólo módulos de Node (>= 18).
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 10000;
const PUB = path.join(__dirname, 'public');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.mjs': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.woff2': 'font/woff2' };

// ---------- estáticos ----------
const server = http.createServer((req, res) => {
  const url = decodeURIComponent((req.url || '/').split('?')[0]);
  if (url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  let file = path.normalize(path.join(PUB, url === '/' ? 'index.html' : url));
  if (!file.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.stat(file, (err, st) => {
    if (!err && st.isDirectory()) file = path.join(file, 'index.html');
    fs.readFile(file, (err2, data) => {
      if (err2) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('No encontrado'); }
      const ext = path.extname(file).toLowerCase();
      res.writeHead(200, { 'content-type': MIME[ext] || 'application/octet-stream', 'cache-control': ext === '.html' ? 'no-cache' : 'public, max-age=3600' });
      res.end(data);
    });
  });
});

// ---------- WebSocket mínimo (RFC 6455, sólo texto) ----------
const rooms = new Map(); // nombre -> Map(peer -> cliente)
let nextId = 1;

function send(c, obj) {
  if (c.dead) return;
  const payload = Buffer.from(JSON.stringify(obj));
  const n = payload.length;
  const head = n < 126 ? Buffer.from([0x81, n]) : n < 65536 ? Buffer.from([0x81, 126, n >> 8, n & 255]) : (() => { const b = Buffer.alloc(10); b[0] = 0x81; b[1] = 127; b.writeBigUInt64BE(BigInt(n), 2); return b; })();
  try { c.sock.write(Buffer.concat([head, payload])); } catch (e) { drop(c); }
}
function roomList(name) { const r = rooms.get(name); return r ? [...r.values()].map(c => ({ peer: c.peer, pr: c.pr })) : []; }
function broadcast(name, obj, except) { const r = rooms.get(name); if (r) for (const c of r.values()) if (c !== except) send(c, obj); }
function leaveRoom(c) {
  if (!c.room) return; const r = rooms.get(c.room); const name = c.room; c.room = null;
  if (r) { r.delete(c.peer); if (!r.size) rooms.delete(name); else broadcast(name, { t: 'left', peer: c.peer }); }
}
function drop(c) { if (c.dead) return; c.dead = true; leaveRoom(c); try { c.sock.destroy(); } catch (e) { } }

function onMessage(c, text) {
  if (text.length > 6000) return; // presencia limitada (~4 KiB)
  let m; try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'join' && typeof m.room === 'string' && /^[a-z0-9][a-z0-9_.-]{0,47}$/.test(m.room)) {
    leaveRoom(c); let r = rooms.get(m.room); if (!r) rooms.set(m.room, r = new Map());
    if (r.size >= 16) return send(c, { t: 'error', code: 'room_full' });
    c.room = m.room; c.pr = {}; r.set(c.peer, c);
    send(c, { t: 'joined', room: m.room, peer: c.peer, peers: roomList(m.room) });
    broadcast(m.room, { t: 'p', peer: c.peer, pr: c.pr }, c);
  } else if (m.t === 'p' && c.room && m.pr && typeof m.pr === 'object') {
    c.pr = m.pr; broadcast(c.room, { t: 'p', peer: c.peer, pr: c.pr }, c);
  } else if (m.t === 'leave') leaveRoom(c);
}

server.on('upgrade', (req, sock) => {
  if ((req.url || '').split('?')[0] !== '/ws' || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const key = req.headers['sec-websocket-key']; if (!key) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, peer: (nextId++).toString(36) + crypto.randomBytes(3).toString('hex'), room: null, pr: {}, buf: Buffer.alloc(0), frag: [], alive: true, dead: false };
  sock.on('data', chunk => {
    c.buf = Buffer.concat([c.buf, chunk]);
    while (c.buf.length >= 2) {
      const b0 = c.buf[0], b1 = c.buf[1], op = b0 & 15, fin = b0 & 128, masked = b1 & 128; let len = b1 & 127, off = 2;
      if (len === 126) { if (c.buf.length < 4) return; len = c.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (c.buf.length < 10) return; len = Number(c.buf.readBigUInt64BE(2)); off = 10; }
      if (len > 1 << 20) return drop(c);
      const need = off + (masked ? 4 : 0) + len; if (c.buf.length < need) return;
      let data = c.buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) { const mk = c.buf.subarray(off, off + 4); data = Buffer.from(data); for (let i = 0; i < data.length; i++) data[i] ^= mk[i & 3]; }
      c.buf = c.buf.subarray(need);
      if (op === 8) return drop(c);
      if (op === 9) { try { sock.write(Buffer.concat([Buffer.from([0x8a, data.length]), data])); } catch (e) { } continue; }
      if (op === 10) { c.alive = true; continue; }
      if (op === 1 || op === 0) { c.frag.push(data); if (fin) { const t = Buffer.concat(c.frag).toString('utf8'); c.frag = []; onMessage(c, t); } }
    }
  });
  sock.on('close', () => drop(c)); sock.on('error', () => drop(c));
  c.timer = setInterval(() => { if (!c.alive) { clearInterval(c.timer); return drop(c); } c.alive = false; try { sock.write(Buffer.from([0x89, 0])); } catch (e) { } }, 25000);
  sock.on('close', () => clearInterval(c.timer));
});

server.listen(PORT, () => console.log('Derrape Total 3D escuchando en el puerto ' + PORT));

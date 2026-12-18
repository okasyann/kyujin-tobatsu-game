// 巨人討伐 オンライン中継サーバー(依存パッケージなし / Node.js 18以上)
// 部屋コードで最大3人(ホスト1 + 参加者2)をつなぎ、メッセージを中継するだけのサーバーです。
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_PAYLOAD = 1 << 20;       // 1MB
const MAX_ROOMS = 500;
const rooms = new Map();           // code -> { host, guests: {1:conn,2:conn}, locked, t }

const INDEX = path.join(__dirname, 'index.html');
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' }); res.end('giant-battle relay: ok (index.html がありません)\n'); return; }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(data);
    });
  } else if (url === '/health') {
    res.writeHead(200, { 'content-type': 'text/plain' });
    res.end('ok rooms=' + rooms.size + '\n');
  } else {
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('not found\n');
  }
});

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  onConnect(socket);
});

function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}

function onConnect(socket) {
  const conn = { socket, room: null, pid: -1, alive: true, buf: Buffer.alloc(0), frag: [], fragOp: 0, closed: false };
  conn.send = (obj) => {
    if (conn.closed || socket.destroyed) return;
    try { socket.write(frame(1, Buffer.from(typeof obj === 'string' ? obj : JSON.stringify(obj)))); } catch (_) {}
  };
  conn.close = () => {
    if (conn.closed) return;
    conn.closed = true;
    try { socket.write(frame(8, Buffer.alloc(0))); } catch (_) {}
    try { socket.end(); } catch (_) {}
    onClose(conn);
  };
  socket.on('data', (d) => {
    conn.buf = Buffer.concat([conn.buf, d]);
    if (conn.buf.length > MAX_PAYLOAD * 2) { conn.close(); return; }
    parse(conn);
  });
  socket.on('close', () => { conn.closed = true; onClose(conn); });
  socket.on('error', () => { conn.closed = true; try { socket.destroy(); } catch (_) {} onClose(conn); });
}

function parse(conn) {
  for (;;) {
    const b = conn.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_PAYLOAD) { conn.close(); return; }
    if (!masked) { conn.close(); return; }
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const data = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
    conn.buf = b.subarray(off + 4 + len);
    if (op === 8) { conn.close(); return; }
    if (op === 9) { try { conn.socket.write(frame(10, data)); } catch (_) {} continue; }
    if (op === 10) { conn.alive = true; continue; }
    if (op === 1 || op === 2 || op === 0) {
      if (op !== 0) { conn.frag = []; conn.fragOp = op; }
      conn.frag.push(data);
      if (fin) { const full = Buffer.concat(conn.frag); conn.frag = []; if (conn.fragOp === 1) onMessage(conn, full.toString('utf8')); }
    }
  }
}

function newCode() {
  for (let i = 0; i < 200; i++) {
    const c = String(1000 + Math.floor(Math.random() * 9000));
    if (!rooms.has(c)) return c;
  }
  return null;
}

function onMessage(conn, text) {
  conn.alive = true;
  let j; try { j = JSON.parse(text); } catch (_) { return; }
  if (!j || typeof j.op !== 'string') return;
  if (j.op === 'ping') return;
  if (j.op === 'host') {
    if (conn.room) return;
    if (rooms.size >= MAX_ROOMS) { conn.send({ op: 'err', m: 'サーバーが混み合っています。しばらくしてからやり直してください' }); return; }
    const code = newCode();
    if (!code) { conn.send({ op: 'err', m: '部屋を作れませんでした' }); return; }
    const room = { code, host: conn, guests: {}, locked: false };
    rooms.set(code, room);
    conn.room = room; conn.pid = 0;
    conn.send({ op: 'hosted', code });
  } else if (j.op === 'join') {
    if (conn.room) return;
    const room = rooms.get(String(j.code || '').trim());
    if (!room) { conn.send({ op: 'err', m: 'その部屋コードは見つかりません' }); return; }
    if (room.locked) { conn.send({ op: 'err', m: 'この部屋はもうゲームが始まっています' }); return; }
    const pid = !room.guests[1] ? 1 : !room.guests[2] ? 2 : 0;
    if (!pid) { conn.send({ op: 'err', m: 'この部屋は満員です(最大3人)' }); return; }
    room.guests[pid] = conn; conn.room = room; conn.pid = pid;
    conn.send({ op: 'joined', pid });
    room.host.send({ op: 'peer', pid });
  } else if (j.op === 'lock') {
    if (conn.room && conn.pid === 0) conn.room.locked = true;
  } else if (j.op === 'm' && conn.room && typeof j.m === 'string') {
    const room = conn.room;
    if (conn.pid === 0) {
      const g = room.guests[j.to | 0];
      if (g) g.send({ op: 'm', m: j.m });
    } else {
      room.host.send({ op: 'm', pid: conn.pid, m: j.m });
    }
  }
}

function onClose(conn) {
  const room = conn.room;
  if (!room) return;
  conn.room = null;
  if (conn.pid === 0) {
    rooms.delete(room.code);
    for (const k in room.guests) { const g = room.guests[k]; if (g) { g.room = null; g.send({ op: 'hostgone' }); g.close(); } }
  } else if (room.guests[conn.pid] === conn) {
    delete room.guests[conn.pid];
    room.host.send({ op: 'gone', pid: conn.pid });
  }
}

// 死んだ接続の掃除と、無料ホスティングのスリープ対策用の ping
setInterval(() => {
  for (const room of rooms.values()) {
    for (const c of [room.host, ...Object.values(room.guests)]) {
      if (!c) continue;
      if (!c.alive) { c.close(); continue; }
      c.alive = false;
      try { c.socket.write(frame(9, Buffer.alloc(0))); } catch (_) {}
    }
  }
}, 30000);

server.listen(PORT, () => console.log('relay listening on ' + PORT));

// Relay untuk Last Card (versi Node.js, untuk Render). Game tetap berjalan di HP host.
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const MAX_GUESTS = 16;
const rooms = new Map(); // kode -> { host, guests: Set }

const server = http.createServer((req, res) => {
  const isRoom = /^\/room\/[A-Z0-9]{5}(\?|$)/.test(req.url);
  res.writeHead(isRoom ? 426 : 200, { 'Content-Type': 'text/plain' });
  res.end(isRoom ? 'Expected websocket' : 'Last Card relay OK');
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 100000 });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://localhost');
  const match = url.pathname.match(/^\/room\/([A-Z0-9]{5})$/);
  if (!match) return socket.destroy();
  wss.handleUpgrade(req, socket, head, (ws) => join(ws, match[1], url.searchParams));
});

const isOpen = (ws) => ws && ws.readyState === 1;

function toHost(room, message) {
  if (isOpen(room.host)) room.host.send(JSON.stringify(message));
}

function join(ws, code, query) {
  ws.on('error', () => {});
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.role = query.get('role') === 'host' ? 'host' : 'guest';
  ws.key = query.get('key') || '';
  ws.id = crypto.randomUUID();

  const room = rooms.get(code) || { host: null, guests: new Set() };
  if (ws.role === 'host') {
    if (isOpen(room.host) && room.host.key !== ws.key) return ws.close(4009); // kode dipakai
    if (room.host) { room.host.replaced = true; room.host.close(1000); }
    room.host = ws;
  } else {
    if (!isOpen(room.host)) return ws.close(4004); // room tidak ada
    for (const old of room.guests) {
      if (old.key !== ws.key) continue;
      room.guests.delete(old);
      toHost(room, { k: 'gone', id: old.id });
      old.close(1000);
    }
    if (room.guests.size >= MAX_GUESTS) return ws.close(4008); // penuh
    room.guests.add(ws);
  }
  rooms.set(code, room);

  ws.on('message', (data, isBinary) => {
    if (isBinary) return;
    const text = data.toString();
    if (ws.role === 'guest') {
      if (room.guests.has(ws)) toHost(room, { k: 'msg', id: ws.id, d: text });
      return;
    }
    if (ws.replaced) return;
    let m;
    try { m = JSON.parse(text); } catch (e) { return; }
    if (!m || m.k !== 'to' || typeof m.d !== 'string') return;
    for (const guest of room.guests) if (guest.id === m.id && isOpen(guest)) guest.send(m.d);
  });

  ws.on('close', () => {
    if (ws.role === 'guest') {
      if (room.guests.delete(ws)) toHost(room, { k: 'gone', id: ws.id });
    } else if (room.host === ws) {
      room.host = null;
    }
    if (!room.host && room.guests.size === 0 && rooms.get(code) === room) rooms.delete(code);
  });
}

// Putuskan sambungan yang sudah mati.
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

server.listen(process.env.PORT || 10000, '0.0.0.0', () => console.log('Relay siap'));

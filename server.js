/**
 * ABYSS RIFT — WebSocket Game Server
 * Node.js + ws library
 *
 * ติดตั้ง: npm install ws
 * รัน:     node server.js
 * หรือ:    PORT=2567 node server.js
 *
 * แต่ละ client เชื่อมต่อผ่าน ws://YOUR_IP:2567
 */

const WebSocket = require('ws');
const PORT = process.env.PORT || 2567;
const wss  = new WebSocket.Server({ port: PORT });

// ── State ──
const clients = new Map();   // ws → { id, name, roomId, charIdx, ready }
const rooms   = new Map();   // roomId → { id, host, players: Set<id>, stageId, started }
let   nextId  = 1;

function uid()  { return String(nextId++).padStart(4,'0'); }
function roomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 4; i++) code += chars[Math.floor(Math.random() * chars.length)];
  return code + '-' + Math.floor(1000 + Math.random() * 9000);
}

function send(ws, msg)   { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg)); }
function broadcast(roomId, msg, excludeId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  for (const [ws, info] of clients) {
    if (info.roomId === roomId && info.id !== excludeId)
      send(ws, msg);
  }
}
function getWsById(id) {
  for (const [ws, info] of clients) if (info.id === id) return ws;
  return null;
}
function getRoomInfo(roomId) {
  const room = rooms.get(roomId);
  if (!room) return null;
  const playerList = {};
  for (const [, info] of clients) {
    if (info.roomId === roomId)
      playerList[info.id] = { id: info.id, name: info.name, charIdx: info.charIdx, ready: info.ready, ping: info.ping || 0 };
  }
  return { ...room, playerList };
}

// ── Connection ──
wss.on('connection', (ws, req) => {
  const id   = uid();
  const info = { id, name: 'Player', roomId: null, charIdx: 0, ready: false, ping: 0, pingTs: 0 };
  clients.set(ws, info);
  console.log(`[+] ${id} connected  (${clients.size} total)`);

  send(ws, { type: 'welcome', id });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const me = clients.get(ws);

    switch (msg.type) {

      // ── Handshake ──
      case 'hello':
        me.name = (msg.name || 'Player').substring(0, 16);
        console.log(`  ${id} hello as "${me.name}"`);
        break;

      // ── Ping ──
      case 'ping':
        send(ws, { type: 'pong', ts: Date.now() });
        break;

      // ── Room list ──
      case 'getRooms': {
        const list = [];
        for (const [rid, room] of rooms) {
          if (room.started) continue;
          const count = [...clients.values()].filter(c => c.roomId === rid).length;
          list.push({ id: rid, hostName: room.hostName, stageId: room.stageId || 0, players: count, max: room.max || 4 });
        }
        send(ws, { type: 'roomList', rooms: list });
        break;
      }

      // ── Create room ──
      case 'createRoom': {
        if (me.roomId) { send(ws, { type: 'roomError', message: 'ออกจากห้องเดิมก่อน' }); break; }
        const rid   = roomCode();
        const max   = Math.min(4, Math.max(1, msg.maxPlayers || 4));
        me.charIdx  = msg.charIdx || 0;
        me.roomId   = rid;
        me.ready    = false;
        rooms.set(rid, { id: rid, host: id, hostName: me.name, max, stageId: msg.stageId || 0, started: false });
        send(ws, { type: 'roomCreated', roomId: rid, isHost: true });
        send(ws, { type: 'playerJoined', player: { id, name: me.name, charIdx: me.charIdx, ready: false, ping: 0 } });
        console.log(`  Room ${rid} created by ${id}`);
        break;
      }

      // ── Join room ──
      case 'joinRoom': {
        const rid  = (msg.roomId || '').toUpperCase().trim();
        const room = rooms.get(rid);
        if (!room)         { send(ws, { type: 'roomError', message: `ไม่พบห้อง ${rid}` }); break; }
        if (room.started)  { send(ws, { type: 'roomError', message: 'เกมเริ่มไปแล้ว' }); break; }
        const count = [...clients.values()].filter(c => c.roomId === rid).length;
        if (count >= room.max) { send(ws, { type: 'roomError', message: 'ห้องเต็มแล้ว' }); break; }
        if (me.roomId)     { send(ws, { type: 'roomError', message: 'ออกจากห้องเดิมก่อน' }); break; }
        me.charIdx = msg.charIdx || 0;
        me.name    = (msg.name || me.name).substring(0, 16);
        me.roomId  = rid;
        me.ready   = false;
        const isHost = room.host === id;
        send(ws, { type: 'roomJoined', roomId: rid, isHost });
        // Send existing players to newcomer
        for (const [, info] of clients) {
          if (info.roomId === rid && info.id !== id)
            send(ws, { type: 'playerJoined', player: { id: info.id, name: info.name, charIdx: info.charIdx, ready: info.ready, ping: info.ping } });
        }
        // Broadcast newcomer to others
        broadcast(rid, { type: 'playerJoined', player: { id, name: me.name, charIdx: me.charIdx, ready: false, ping: 0 } }, id);
        console.log(`  ${id} joined room ${rid}`);
        break;
      }

      // ── Leave room ──
      case 'leaveRoom': {
        _leaveRoom(ws, me);
        break;
      }

      // ── Ready ──
      case 'ready': {
        me.ready   = !!msg.ready;
        me.charIdx = msg.charIdx ?? me.charIdx;
        broadcast(me.roomId, { type: 'playerReady', id, ready: me.ready });
        break;
      }

      // ── Stage select (host only) ──
      case 'stageSelect': {
        const room = rooms.get(me.roomId);
        if (room && room.host === id) {
          room.stageId = msg.stageId || 0;
          broadcast(me.roomId, { type: 'stageSelect', stageId: room.stageId });
        }
        break;
      }

      // ── Start game (host only) ──
      case 'startGame': {
        const room = rooms.get(me.roomId);
        if (!room || room.host !== id) break;
        room.started   = true;
        room.stageId   = msg.stageId ?? room.stageId;
        // Build players map
        const players  = {};
        for (const [, info] of clients) {
          if (info.roomId === me.roomId)
            players[info.id] = { id: info.id, name: info.name, charIdx: info.charIdx };
        }
        broadcast(me.roomId, { type: 'gameStart', players, stageId: room.stageId });
        send(ws, { type: 'gameStart', players, stageId: room.stageId });
        console.log(`  Room ${me.roomId} game started`);
        break;
      }

      // ── Input relay (forward to all in room except sender) ──
      case 'input': {
        if (!me.roomId) break;
        broadcast(me.roomId, {
          type: 'playerInput', id,
          keys: msg.keys, angle: msg.angle, skill: msg.skill, seq: msg.seq,
        }, id);
        break;
      }

      // ── Host broadcasts authoritative enemy death ──
      case 'enemyDead': {
        if (!me.roomId) break;
        broadcast(me.roomId, { type: 'enemyDead', eid: msg.eid }, id);
        break;
      }

      // ── Chat ──
      case 'chat': {
        if (!me.roomId) break;
        broadcast(me.roomId, { type: 'chat', id, name: me.name, text: (msg.text||'').substring(0,120) });
        break;
      }
    }
  });

  ws.on('close', () => {
    const me = clients.get(ws);
    if (me) _leaveRoom(ws, me);
    clients.delete(ws);
    console.log(`[-] ${id} disconnected  (${clients.size} total)`);
  });

  ws.on('error', () => {});
});

function _leaveRoom(ws, me) {
  if (!me.roomId) return;
  const rid  = me.roomId;
  const room = rooms.get(rid);
  broadcast(rid, { type: 'playerLeft', id: me.id }, me.id);
  me.roomId = null;
  me.ready  = false;
  if (room) {
    const remaining = [...clients.values()].filter(c => c.roomId === rid).length;
    if (remaining === 0) { rooms.delete(rid); console.log(`  Room ${rid} deleted`); }
    else if (room.host === me.id) {
      // Pass host to next player
      const next = [...clients.values()].find(c => c.roomId === rid);
      if (next) { room.host = next.id; broadcast(rid, { type: 'newHost', id: next.id }); }
    }
  }
}

console.log(`ABYSS RIFT Server listening on ws://0.0.0.0:${PORT}`);
console.log(`Local:   ws://localhost:${PORT}`);
console.log(`Network: ws://<YOUR_IP>:${PORT}`);

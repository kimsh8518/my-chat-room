const express = require('express');
const http = require('node:http');
const path = require('node:path');
const { Server } = require('socket.io');
const app = express();
const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 8192 });
const password = process.env.HOST_PASSWORD;
if (!password || password.length < 12) {
  throw new Error('HOST_PASSWORD must be at least 12 characters');
}
app.get('/', (_, res) => res.sendFile(path.join(__dirname, 'index.html')));

let host = null, notice = '';
let watch = null;
function watchSnapshot() {
  if (!watch) return null;
  return { id: watch.id, playing: watch.playing, position: watch.position + (watch.playing ? Math.max(0, Date.now() - watch.updatedAt) / 1000 : 0) };
}
const members = new Map();
const pending = new Map();
const clean = (value, limit) => typeof value === 'string' ? value.trim().slice(0, limit) : '';
const tell = (id, event, data) => io.to(id).emit(event, data);
function update() {
  io.emit('status', Boolean(host));
  const people = [...members].map(([id, name]) => ({ id, name, host: id === host }));
  for (const id of members.keys()) tell(id, 'people', people);
  if (host) tell(host, 'pending', [...pending].map(([id, name]) => ({ id, name })));
}
function broadcast(event, data) {
  for (const id of members.keys()) tell(id, event, data);
}
function enter(socket, name) {
  members.set(socket.id, name);
  pending.delete(socket.id);
  socket.emit('entered', { name, host: socket.id === host, notice, watch: watchSnapshot() });
  update();
}
function closeRoom() {
  for (const id of new Set([...members.keys(), ...pending.keys()])) {
    tell(id, 'exit', '방이 닫혔습니다.');
  }
  host = null; notice = ''; watch = null; members.clear(); pending.clear();
  update();
}

io.on('connection', socket => {
  socket.emit('status', Boolean(host));
  const error = text => socket.emit('problem', text);
  let lastAction = 0;
  const allowed = () => {
    const now = Date.now();
    if (now - lastAction < 500) return false;
    lastAction = now;
    return true;
  };
  socket.on('hostLogin', value => {
    if (!allowed()) return;
    if (host || members.has(socket.id) || pending.has(socket.id)) return error('이미 입장 중이거나 방장이 있습니다.');
    if (value !== password) return error('방장 암호가 틀렸습니다.');
    host = socket.id;
    enter(socket, '방장');
  });
  socket.on('join', value => {
    if (!allowed()) return;
    if (!host) return error('방장이 먼저 들어와야 합니다.');
    if (members.has(socket.id) || pending.has(socket.id)) return;
    const name = clean(value, 20);
    if (!name || name === '방장' || [...members.values(), ...pending.values()].some(n => n.toLowerCase() === name.toLowerCase())) return error('다른 닉네임을 입력하세요.');
    if (pending.size >= 30 || members.size >= 50) return error('입장 인원이 가득 찼습니다.');
    pending.set(socket.id, name);
    socket.emit('waiting');
    update();
  });
  socket.on('decision', data => {
    if (socket.id !== host || !data || typeof data.id !== 'string' || !pending.has(data.id)) return;
    const guest = io.sockets.sockets.get(data.id);
    const name = pending.get(data.id);
    pending.delete(data.id);
    if (guest && data.accept === true && members.size < 50) enter(guest, name);
    else { if (guest) guest.emit('exit', '입장 요청이 수락되지 않았습니다.'); update(); }
  });
  socket.on('message', value => {
    if (!members.has(socket.id) || !allowed()) return;
    const text = clean(value, 500);
    if (text) broadcast('message', { name: members.get(socket.id), text, time: Date.now() });
  });
  socket.on('notice', value => {
    if (socket.id !== host) return;
    notice = clean(value, 200);
    broadcast('notice', notice);
  });
  socket.on('kick', id => {
    if (socket.id !== host || id === host || !members.has(id)) return;
    members.delete(id);
    tell(id, 'exit', '방장이 회원님을 내보냈습니다.');
    update();
  });
  let lastWatch = 0;
  socket.on('watchSet', id => {
    if (socket.id !== host) return;
    if (id !== null && (typeof id !== 'string' || !/^[A-Za-z0-9_-]{11}$/.test(id))) return error('올바른 유튜브 영상 링크를 입력하세요.');
    watch = id === null ? null : { id, playing: false, position: 0, updatedAt: Date.now() };
    broadcast('watchState', watchSnapshot());
  });
  socket.on('watchSync', data => {
    if (socket.id !== host || !watch || !data || data.id !== watch.id || typeof data.playing !== 'boolean' || !Number.isFinite(data.position) || data.position < 0 || data.position > 86400 * 7) return;
    const now = Date.now();
    if (now - lastWatch < 250) return;
    lastWatch = now;
    watch = { id: watch.id, playing: data.playing, position: data.position, updatedAt: now };
    broadcast('watchState', watchSnapshot());
  });
  socket.on('closeRoom', () => { if (socket.id === host) closeRoom(); });
  socket.on('disconnect', () => {
    if (socket.id === host) return closeRoom();
    const wasMember = members.delete(socket.id);
    const wasPending = pending.delete(socket.id);
    if (wasMember || wasPending) update();
  });
});
server.listen(process.env.PORT || 3000, '0.0.0.0');

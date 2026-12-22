import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import { createServer } from 'node:http';
import { Server } from 'socket.io';
import { createClient } from '@supabase/supabase-js';

const { PORT = 3000, SUPABASE_URL, SUPABASE_PUBLISHABLE_KEY, CLIENT_ORIGIN = '*' } = process.env;
if (!SUPABASE_URL || !SUPABASE_PUBLISHABLE_KEY) throw new Error('Missing SUPABASE_URL or SUPABASE_PUBLISHABLE_KEY');
const supabase = createClient(SUPABASE_URL, SUPABASE_PUBLISHABLE_KEY, { auth: { persistSession: false, autoRefreshToken: false } });
const app = express();
app.use(cors({ origin: CLIENT_ORIGIN === '*' ? true : CLIENT_ORIGIN.split(',').map(x => x.trim()) }));
app.get('/health', (_req, res) => res.json({ ok: true, service: 'autobahn-duell', rooms: rooms.size }));
const httpServer = createServer(app);
const io = new Server(httpServer, { cors: { origin: CLIENT_ORIGIN === '*' ? true : CLIENT_ORIGIN.split(',').map(x => x.trim()), methods: ['GET', 'POST'] }, maxHttpBufferSize: 16_000 });

const rooms = new Map();
const socketUsers = new Map();
const tracks = new Set(['de', 'ch', 'it', 'jp', 'us', 'dubai']);
const makeCode = () => { const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let s=''; for(let i=0;i<6;i++) s += chars[Math.floor(Math.random()*chars.length)]; return s; };
const safeName = x => String(x || 'Driver').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0,16) || 'Driver';
const safeNum = (x, min, max) => Number.isFinite(Number(x)) ? Math.max(min, Math.min(max, Number(x))) : 0;
function removeFromRoom(socket) {
  const code = socket.data.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  if (room) {
    room.players.delete(socket.id);
    socket.to(code).emit('player:left', { id: socket.id }); io.to(code).emit('room:players', { players:publicPlayers(room) });
    if (!room.players.size) rooms.delete(code);
    else io.to(code).emit('room:count', { count: room.players.size });
  }
  socket.leave(code);
  socket.data.roomCode = null;
}
function publicPlayers(room) { return [...room.players.entries()].map(([id,p]) => ({ id, n:p.name, c:p.car, ready:!!p.ready })); }
function tryStart(room) {
  if (room.started || room.players.size < 2) return;
  if (![...room.players.values()].every(p => p.ready)) return;
  room.started = true;
  io.to(room.code).emit('race:start', { code: room.code, track: room.track });
  io.to(room.code).emit('race:players', publicPlayers(room));
}

io.use(async (socket, next) => {
  try {
    const token = socket.handshake.auth?.token;
    if (!token) return next(new Error('Sign in to Supabase first.'));
    const { data, error } = await supabase.auth.getUser(token);
    if (error || !data.user) return next(new Error('Invalid or expired login session.'));
    socket.data.user = data.user;
    next();
  } catch { next(new Error('Authentication failed.')); }
});

io.on('connection', socket => {
  const user = socket.data.user;
  socketUsers.set(socket.id, user.id);
  socket.data.lastStateAt = 0;
  socket.data.lastChatAt = 0;

  socket.on('room:create', (payload = {}, ack = () => {}) => {
    removeFromRoom(socket);
    const track = tracks.has(payload.track) ? payload.track : 'de';
    let code; do { code = makeCode(); } while (rooms.has(code));
    const room = { code, track, started:false, players:new Map() };
    room.players.set(socket.id, { userId:user.id, name:safeName(user.user_metadata?.username || user.email?.split('@')[0]), car:'rs', ready:false, state:{s:0,d:0,v:0} });
    rooms.set(code, room); socket.join(code); socket.data.roomCode=code;
    ack({ code, track, players:publicPlayers(room) }); io.to(code).emit('room:players', { players:publicPlayers(room) });
  });

  socket.on('room:join', (payload = {}, ack = () => {}) => {
    const code = String(payload.code || '').trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) return ack({ error:'Room not found. Check the code.' });
    if (room.started) return ack({ error:'This race has already started.' });
    if (room.players.size >= 4) return ack({ error:'This room is full (maximum 4 players).' });
    removeFromRoom(socket);
    room.players.set(socket.id, { userId:user.id, name:safeName(user.user_metadata?.username || user.email?.split('@')[0]), car:'rs', ready:false, state:{s:0,d:0,v:0} });
    socket.join(code); socket.data.roomCode=code;
    io.to(code).emit('room:count', { count:room.players.size });
    io.to(code).emit('room:players', { players:publicPlayers(room) });
    ack({ code, track:room.track, count:room.players.size, players:publicPlayers(room) });
  });

  socket.on('room:players', (_payload = {}, ack = () => {}) => { const room=rooms.get(socket.data.roomCode); ack(room?{players:publicPlayers(room)}:{error:'Join a room first.'}); });

  socket.on('race:ready', (_payload = {}, ack = () => {}) => {
    const room = rooms.get(socket.data.roomCode);
    if (!room) return ack({ error:'Join a room first.' });
    const player = room.players.get(socket.id);
    if (!player) return ack({ error:'Player session missing.' });
    player.ready=true; ack({ ok:true }); tryStart(room);
  });

  socket.on('race:state', (payload = {}) => {
    const now = Date.now();
    if (now - socket.data.lastStateAt < 65) return;
    socket.data.lastStateAt=now;
    const room = rooms.get(socket.data.roomCode); if (!room?.started) return;
    const p = room.players.get(socket.id); if (!p) return;
    p.state = { s:safeNum(payload.s,0,10_000_000), d:safeNum(payload.d,-12,12), v:safeNum(payload.v,0,500) };
    p.car = /^[a-z0-9_-]{1,24}$/i.test(String(payload.c||'')) ? String(payload.c) : 'rs';
    socket.to(room.code).emit('race:state', { id:socket.id, n:p.name, c:p.car, ...p.state });
  });

  socket.on('chat:send', (payload = {}, ack = () => {}) => {
    const now=Date.now(); if(now-socket.data.lastChatAt<700) return ack({error:'Please wait before sending another message.'});
    const room=rooms.get(socket.data.roomCode); if(!room) return ack({error:'Join a room to use chat.'});
    const text=String(payload.text||'').replace(/[<>\u0000-\u001f]/g,'').trim().slice(0,120);
    if(!text) return ack({error:'Message is empty.'});
    socket.data.lastChatAt=now;
    io.to(room.code).emit('chat:message',{name:room.players.get(socket.id)?.name||'Driver',text}); ack({ok:true});
  });

  socket.on('room:leave', () => removeFromRoom(socket));
  socket.on('disconnect', () => { removeFromRoom(socket); socketUsers.delete(socket.id); });
});

httpServer.listen(Number(PORT), '0.0.0.0', () => console.log(`Autobahn-Duell server listening on ${PORT}`));

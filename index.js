// ============================================================
// myb-relay/index.js — Socket.IO relay server
//
// Dumb pipe: forwards events between phone clients (/)
// and home server (/relay namespace). No business logic.
//
// Namespaces:
//   /       — Public: phone clients connect here
//   /relay  — Internal: home server connects with RELAY_SECRET
// ============================================================

const express = require('express');
const { createServer } = require('http');
const { Server } = require('socket.io');

const PORT = parseInt(process.env.PORT || '10000');
const RELAY_SECRET = process.env.RELAY_SECRET || '';

if (!RELAY_SECRET) {
  console.error('[Relay] RELAY_SECRET non configurato — uscita');
  process.exit(1);
}

// ============================================================
// EXPRESS + HTTP SERVER
// ============================================================
const app = express();
const server = createServer(app);

// ============================================================
// SOCKET.IO SERVER
// ============================================================
const io = new Server(server, {
  cors: {
    origin: ['https://chat.superlumo.com', /^http:\/\/localhost:\d+$/],
    methods: ['GET', 'POST'],
  },
  maxHttpBufferSize: 5 * 1024 * 1024, // 5MB per upload via socket
});

// Reference to the single backend connection
let backendSocket = null;

// ============================================================
// HEALTH ENDPOINT
// ============================================================
app.get('/health', (_req, res) => {
  res.json({
    status: 'ok',
    clients: io.of('/').sockets.size,
    backend: backendSocket?.connected || false,
  });
});

// ============================================================
// / NAMESPACE — Public (phone clients)
// ============================================================
const publicNs = io.of('/');

publicNs.on('connection', (phone) => {
  console.log(`[Relay] Phone connected: ${phone.id}`);

  // Forward ALL events from phone to backend
  phone.onAny((event, ...args) => {
    if (!backendSocket || !backendSocket.connected) {
      console.warn(`[Relay] No backend — dropping ${event} from ${phone.id}`);
      return;
    }
    backendSocket.emit('client:event', { socketId: phone.id, event, args });
  });

  // Phone disconnected — notify backend
  phone.on('disconnect', (reason) => {
    console.log(`[Relay] Phone disconnected: ${phone.id} (${reason})`);
    if (backendSocket && backendSocket.connected) {
      backendSocket.emit('client:disconnect', { socketId: phone.id });
    }
  });
});

// ============================================================
// /relay NAMESPACE — Internal (home server)
// ============================================================
const relayNs = io.of('/relay');

// Auth middleware: validate RELAY_SECRET
relayNs.use((socket, next) => {
  if (socket.handshake.auth?.secret === RELAY_SECRET) {
    next();
  } else {
    console.warn('[Relay] Backend auth failed');
    next(new Error('unauthorized'));
  }
});

relayNs.on('connection', (socket) => {
  console.log('[Relay] Backend connected');
  backendSocket = socket;

  // --------------------------------------------------------
  // relay:to-room — Emit to all sockets in a room
  // --------------------------------------------------------
  socket.on('relay:to-room', ({ room, event, data }) => {
    if (!room || !event) return;
    publicNs.to(room).emit(event, data);
  });

  // --------------------------------------------------------
  // relay:to-socket — Emit to a specific phone socket
  // --------------------------------------------------------
  socket.on('relay:to-socket', ({ socketId, event, data }) => {
    if (!socketId || !event) return;
    const target = publicNs.sockets.get(socketId);
    if (target) {
      target.emit(event, data);
    } else {
      console.warn(`[Relay] Socket ${socketId} not found for relay:to-socket`);
    }
  });

  // --------------------------------------------------------
  // relay:broadcast — Emit to room EXCEPT one socket
  // Uses socket.to(room) which naturally excludes sender
  // --------------------------------------------------------
  socket.on('relay:broadcast', ({ room, exclude, event, data }) => {
    if (!room || !event) return;
    if (exclude) {
      const excludeSocket = publicNs.sockets.get(exclude);
      if (excludeSocket) {
        // socket.to(room) emits to room excluding the socket itself
        excludeSocket.to(room).emit(event, data);
      } else {
        // Excluded socket gone — emit to entire room
        publicNs.to(room).emit(event, data);
      }
    } else {
      publicNs.to(room).emit(event, data);
    }
  });

  // --------------------------------------------------------
  // relay:disconnect — Force-disconnect a phone socket
  // --------------------------------------------------------
  socket.on('relay:disconnect', ({ socketId }) => {
    if (!socketId) return;
    const target = publicNs.sockets.get(socketId);
    if (target) {
      target.disconnect(true);
      console.log(`[Relay] Force-disconnected ${socketId}`);
    }
  });

  // --------------------------------------------------------
  // relay:join-room — Join a phone socket to a room
  // --------------------------------------------------------
  socket.on('relay:join-room', ({ socketId, room }) => {
    if (!socketId || !room) return;
    const target = publicNs.sockets.get(socketId);
    if (target) {
      target.join(room);
      console.log(`[Relay] Socket ${socketId} joined room ${room}`);
    } else {
      console.warn(`[Relay] Socket ${socketId} not found for relay:join-room`);
    }
  });

  // Backend disconnected
  socket.on('disconnect', (reason) => {
    console.log(`[Relay] Backend disconnected: ${reason}`);
    if (backendSocket === socket) {
      backendSocket = null;
    }
  });
});

// ============================================================
// START SERVER
// ============================================================
server.listen(PORT, () => {
  console.log('');
  console.log('  ╔══════════════════════════════════════╗');
  console.log('  ║         MYB-RELAY Server             ║');
  console.log('  ║   Socket.IO Relay (dumb pipe)        ║');
  console.log('  ╠══════════════════════════════════════╣');
  console.log(`  ║   Port: ${PORT}                        ║`);
  console.log('  ╚══════════════════════════════════════╝');
  console.log('');
});


require("dotenv").config();

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { createClient } = require("@supabase/supabase-js");

const app = express();
const server = http.createServer(app);

const PORT = process.env.PORT || 3000;

const SUPABASE_URL = process.env.SUPABASE_URL;
const SUPABASE_PUBLISHABLE_KEY =
  process.env.SUPABASE_PUBLISHABLE_KEY;
const SUPABASE_SECRET_KEY = process.env.SUPABASE_SECRET_KEY;

if (!SUPABASE_URL || !SUPABASE_PUBLISHABLE_KEY || !SUPABASE_SECRET_KEY) {
  throw new Error("Missing Supabase environment variables.");
}

// Client for verifying player access tokens
const supabaseAuth = createClient(
  SUPABASE_URL,
  SUPABASE_PUBLISHABLE_KEY,
  {
    auth: {
      autoRefreshToken: false,
      persistSession: false
    }
  }
);

// Backend-only client. Never expose its key to the browser.
const supabaseDB = createClient(
  SUPABASE_URL,
  SUPABASE_SECRET_KEY,
  {
    auth: {
      autoRefreshToken: false,
      persistSession: false
    }
  }
);

const io = new Server(server, {
  cors: {
    origin: process.env.CLIENT_ORIGIN || "*",
    methods: ["GET", "POST"]
  }
});

app.use(express.json({ limit: "20kb" }));

app.get("/", (req, res) => {
  res.json({
    name: "Autobahn-Duell Server",
    status: "online"
  });
});

app.get("/health", (req, res) => {
  res.json({ status: "ok" });
});

// Verify Supabase access token before connecting
io.use(async (socket, next) => {
  try {
    const token = socket.handshake.auth?.token;

    if (!token) {
      return next(new Error("Authentication required"));
    }

    const { data, error } = await supabaseAuth.auth.getUser(token);

    if (error || !data.user) {
      return next(new Error("Invalid or expired token"));
    }

    socket.user = data.user;
    next();
  } catch (error) {
    next(new Error("Authentication failed"));
  }
});

// Temporary in-memory rooms.
// These are a prototype, not persistent multiplayer matches.
const rooms = new Map();

function makeRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code;

  do {
    code = Array.from(
      { length: 6 },
      () => chars[Math.floor(Math.random() * chars.length)]
    ).join("");
  } while (rooms.has(code));

  return code;
}

function getPlayerRoom(socket) {
  for (const [code, room] of rooms) {
    if (room.players.has(socket.id)) {
      return { code, room };
    }
  }

  return null;
}

io.on("connection", (socket) => {
  const userId = socket.user.id;

  console.log("Player connected:", userId);

  socket.on("room:create", (callback) => {
    if (typeof callback !== "function") return;

    const code = makeRoomCode();

    const room = {
      host: socket.id,
      players: new Map([
        [socket.id, {
          userId,
          ready: false
        }]
      ]),
      started: false
    };

    rooms.set(code, room);
    socket.join(code);

    callback({
      success: true,
      roomCode: code
    });
  });

  socket.on("room:join", ({ roomCode } = {}, callback) => {
    if (typeof callback !== "function") return;

    const code = String(roomCode || "").trim().toUpperCase();
    const room = rooms.get(code);

    if (!room) {
      return callback({
        success: false,
        message: "Room not found"
      });
    }

    if (room.started || room.players.size >= 4) {
      return callback({
        success: false,
        message: "Room is full or already started"
      });
    }

    if (getPlayerRoom(socket)) {
      return callback({
        success: false,
        message: "You are already in a room"
      });
    }

    room.players.set(socket.id, {
      userId,
      ready: false
    });

    socket.join(code);

    io.to(code).emit("room:players", {
      players: Array.from(room.players.values())
    });

    callback({
      success: true,
      roomCode: code
    });
  });

  socket.on("player:ready", (callback) => {
    if (typeof callback !== "function") return;

    const found = getPlayerRoom(socket);

    if (!found || found.room.started) {
      return callback({ success: false });
    }

    found.room.players.get(socket.id).ready = true;

    io.to(found.code).emit("room:players", {
      players: Array.from(found.room.players.values())
    });

    callback({ success: true });
  });

  socket.on("race:start", (callback) => {
    if (typeof callback !== "function") return;

    const found = getPlayerRoom(socket);

    if (!found) {
      return callback({ success: false, message: "Not in a room" });
    }

    const { code, room } = found;

    if (room.host !== socket.id) {
      return callback({ success: false, message: "Only host can start" });
    }

    if (room.started || room.players.size < 2) {
      return callback({
        success: false,
        message: "At least two players are required"
      });
    }

    const everyoneReady = Array.from(room.players.values())
      .every(player => player.ready);

    if (!everyoneReady) {
      return callback({
        success: false,
        message: "Not everyone is ready"
      });
    }

    room.started = true;

    io.to(code).emit("race:started", {
      roomCode: code
    });

    callback({ success: true });
  });

  // Prototype only: relay messages with basic size checks.
  // A real racing server must validate movement and calculate race state itself.
  socket.on("race:input", (input) => {
    const found = getPlayerRoom(socket);

    if (!found || !found.room.started) return;

    if (
      !input ||
      typeof input !== "object" ||
      Buffer.byteLength(JSON.stringify(input)) > 1000
    ) {
      return;
    }

    socket.to(found.code).emit("race:player-input", {
      userId,
      input
    });
  });

  socket.on("disconnect", () => {
    const found = getPlayerRoom(socket);

    if (!found) return;

    const { code, room } = found;

    room.players.delete(socket.id);

    if (room.players.size === 0) {
      rooms.delete(code);
    } else {
      if (room.host === socket.id) {
        room.host = room.players.keys().next().value;
      }

      io.to(code).emit("room:players", {
        players: Array.from(room.players.values())
      });
    }

    console.log("Player disconnected:", userId);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Autobahn-Duell server running on port ${PORT}`);
});

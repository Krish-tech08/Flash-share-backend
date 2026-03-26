const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");
const crypto = require("crypto");

const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  maxHttpBufferSize: 50 * 1024 * 1024, // 50MB per chunk
  pingTimeout: 60000,
  pingInterval: 25000,
});

// ─── In-Memory Session Store ───────────────────────────────────────────────
// sessions[sessionId] = { hostSocket, clientSocket, hostId, clientId, createdAt }
const sessions = new Map();

// Reverse lookup: socketId → sessionId (for disconnect cleanup)
const socketToSession = new Map();

// ─── Utilities ────────────────────────────────────────────────────────────
function generateSessionId(length = 6) {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"; // No 0/O/1/I confusion
  let id = "";
  const bytes = crypto.randomBytes(length);
  for (let i = 0; i < length; i++) {
    id += chars[bytes[i] % chars.length];
  }
  return id;
}

function generateUniqueSessionId() {
  let id;
  let attempts = 0;
  do {
    id = generateSessionId();
    attempts++;
    if (attempts > 100) throw new Error("Session ID space exhausted");
  } while (sessions.has(id));
  return id;
}

function cleanupSession(sessionId, reason = "disconnect") {
  const session = sessions.get(sessionId);
  if (!session) return;

  console.log(`[Session ${sessionId}] Cleaning up — reason: ${reason}`);

  // Notify both parties
  if (session.hostSocket) {
    socketToSession.delete(session.hostSocket.id);
    if (reason !== "host_disconnect") {
      session.hostSocket.emit("session-ended", { reason, sessionId });
    }
  }
  if (session.clientSocket) {
    socketToSession.delete(session.clientSocket.id);
    if (reason !== "client_disconnect") {
      session.clientSocket.emit("session-ended", { reason, sessionId });
    }
  }

  // Leave room
  io.socketsLeave(sessionId);
  sessions.delete(sessionId);
}

function getSessionStats() {
  const active = sessions.size;
  let connected = 0;
  for (const [, s] of sessions) {
    if (s.hostSocket && s.clientSocket) connected++;
  }
  return { activeSessions: active, connectedPairs: connected };
}

// ─── Static Web Client ─────────────────────────────────────────────────────
app.use(express.static(path.join(__dirname, "public")));

// ─── REST Endpoints ────────────────────────────────────────────────────────
app.get("/health", (req, res) => {
  res.json({ status: "ok", ...getSessionStats() });
});

app.get("/session/:id/exists", (req, res) => {
  const exists = sessions.has(req.params.id.toUpperCase());
  res.json({ exists });
});

// ─── Socket.io Events ─────────────────────────────────────────────────────
io.on("connection", (socket) => {
  const clientIp =
    socket.handshake.headers["x-forwarded-for"] ||
    socket.handshake.address;
  console.log(`[+] Socket connected: ${socket.id} (${clientIp})`);

  // ── HOST: Android creates a new session ──────────────────────────────────
  socket.on("create-session", (data, ack) => {
    let sessionId;
    try {
      sessionId = generateUniqueSessionId();
    } catch (err) {
      const msg = "Failed to generate session ID";
      console.error(msg, err);
      if (typeof ack === "function") ack({ error: msg });
      return;
    }

    const deviceName = data?.deviceName || "Android Device";
    const session = {
      hostSocket: socket,
      clientSocket: null,
      hostId: socket.id,
      clientId: null,
      deviceName,
      createdAt: Date.now(),
    };

    sessions.set(sessionId, session);
    socketToSession.set(socket.id, sessionId);
    socket.join(sessionId);

    console.log(
      `[Session ${sessionId}] Created by host ${socket.id} (${deviceName})`
    );

    // Notify host
    socket.emit("session-created", { sessionId, deviceName });
    if (typeof ack === "function") ack({ sessionId });
  });

  // ── CLIENT: Web browser joins a session ──────────────────────────────────
  socket.on("join-session", (data, ack) => {
    const sessionId =
      typeof data === "string"
        ? data.toUpperCase()
        : (data?.sessionId || "").toUpperCase();

    if (!sessionId) {
      const msg = "Session ID is required";
      socket.emit("join-error", { message: msg });
      if (typeof ack === "function") ack({ error: msg });
      return;
    }

    const session = sessions.get(sessionId);
    if (!session) {
      const msg = `Session "${sessionId}" not found or expired`;
      socket.emit("join-error", { message: msg });
      if (typeof ack === "function") ack({ error: msg });
      return;
    }

    if (session.clientSocket) {
      const msg = "Session already has a connected client";
      socket.emit("join-error", { message: msg });
      if (typeof ack === "function") ack({ error: msg });
      return;
    }

    // Attach client
    session.clientSocket = socket;
    session.clientId = socket.id;
    socketToSession.set(socket.id, sessionId);
    socket.join(sessionId);

    console.log(
      `[Session ${sessionId}] Client joined: ${socket.id}`
    );

    const payload = {
      sessionId,
      deviceName: session.deviceName,
      message: "Connected successfully",
    };

    // Notify both sides
    session.hostSocket.emit("session-joined", payload);
    socket.emit("session-joined", payload);

    if (typeof ack === "function") ack({ success: true, ...payload });
  });

  // ── FILE TRANSFER: Relay chunks between devices ───────────────────────────
  socket.on("file-chunk", (data) => {
    const sessionId = socketToSession.get(socket.id);
    if (!sessionId) {
      socket.emit("transfer-error", { message: "Not in a session" });
      return;
    }

    const session = sessions.get(sessionId);
    if (!session) {
      socket.emit("transfer-error", { message: "Session not found" });
      return;
    }

    // Determine target (relay to the OTHER party)
    const isHost = socket.id === session.hostId;
    const targetSocket = isHost ? session.clientSocket : session.hostSocket;

    if (!targetSocket) {
      socket.emit("transfer-error", { message: "Peer not connected" });
      return;
    }

    // Forward the chunk
    targetSocket.emit("file-chunk", {
      fileName: data.fileName,
      fileSize: data.fileSize,
      chunkIndex: data.chunkIndex,
      totalChunks: data.totalChunks,
      chunk: data.chunk, // ArrayBuffer / Buffer
      mimeType: data.mimeType || "application/octet-stream",
      transferId: data.transferId,
    });
  });

  // ── FILE META: Signal start of a new file transfer ────────────────────────
  socket.on("file-start", (data) => {
    const sessionId = socketToSession.get(socket.id);
    if (!sessionId) return;

    const session = sessions.get(sessionId);
    if (!session) return;

    const isHost = socket.id === session.hostId;
    const targetSocket = isHost ? session.clientSocket : session.hostSocket;
    if (targetSocket) {
      targetSocket.emit("file-start", data);
    }
  });

  // ── FILE END: Signal completion of a file ─────────────────────────────────
  socket.on("file-end", (data) => {
    const sessionId = socketToSession.get(socket.id);
    if (!sessionId) return;

    const session = sessions.get(sessionId);
    if (!session) return;

    const isHost = socket.id === session.hostId;
    const targetSocket = isHost ? session.clientSocket : session.hostSocket;
    if (targetSocket) {
      targetSocket.emit("file-end", data);
    }
  });

  // ── PING/KEEP-ALIVE ───────────────────────────────────────────────────────
  socket.on("keep-alive", () => {
    socket.emit("keep-alive-ack", { ts: Date.now() });
  });

  // ── DISCONNECT ────────────────────────────────────────────────────────────
  socket.on("disconnect", (reason) => {
    console.log(`[-] Socket disconnected: ${socket.id} — ${reason}`);

    const sessionId = socketToSession.get(socket.id);
    if (!sessionId) return;

    const session = sessions.get(sessionId);
    if (!session) return;

    if (socket.id === session.hostId) {
      console.log(`[Session ${sessionId}] Host disconnected`);
      cleanupSession(sessionId, "host_disconnect");
    } else if (socket.id === session.clientId) {
      console.log(`[Session ${sessionId}] Client disconnected`);
      // Keep session alive — host can wait for a new client
      session.clientSocket = null;
      session.clientId = null;
      socketToSession.delete(socket.id);
      session.hostSocket?.emit("client-disconnected", {
        sessionId,
        message: "Client disconnected. Waiting for reconnection...",
      });
    }
  });
});

// ─── Session Expiry (stale sessions after 30 min) ─────────────────────────
setInterval(() => {
  const now = Date.now();
  const TTL = 30 * 60 * 1000; // 30 minutes

  for (const [sessionId, session] of sessions) {
    if (now - session.createdAt > TTL) {
      console.log(`[Session ${sessionId}] Expired after 30 min`);
      cleanupSession(sessionId, "expired");
    }
  }
}, 60 * 1000); // Check every minute

// ─── Start Server ─────────────────────────────────────────────────────────
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`\n🚀 FlashShare relay server running on port ${PORT}`);
  console.log(`   Local:   http://localhost:${PORT}`);
  console.log(`   Health:  http://localhost:${PORT}/health\n`);
});
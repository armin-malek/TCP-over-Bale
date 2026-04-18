require("dotenv").config();
const crypto = require("crypto");
const fsp = require("fs/promises");
const net = require("net");
const os = require("os");
const path = require("path");
const { performance } = require("perf_hooks");
const TelegramBot = require("node-telegram-bot-api");

const PROTOCOL_VERSION = 1;
const MESSAGE_TYPE = "tunnel";
const MESSAGE_FROM_CLIENT = "client";
const MESSAGE_FROM_SERVER = "server";

const MESSAGE_CHUNK_BYTES = Math.max(
  256,
  Number.parseInt(process.env.MESSAGE_CHUNK_BYTES || "1800", 10),
);
const ATTACHMENT_THRESHOLD_BYTES = Math.max(
  MESSAGE_CHUNK_BYTES + 1,
  Number.parseInt(process.env.ATTACHMENT_THRESHOLD_BYTES || `${32 * 1024}`, 10),
);
const ATTACHMENT_MAX_BYTES = Math.max(
  ATTACHMENT_THRESHOLD_BYTES,
  Number.parseInt(process.env.ATTACHMENT_MAX_BYTES || `${8 * 1024 * 1024}`, 10),
);
const SEND_FLUSH_MS = Math.max(
  1,
  Number.parseInt(process.env.SEND_FLUSH_MS || "40", 10),
);
const RESEND_CACHE_SIZE = Math.max(
  16,
  Number.parseInt(process.env.RESEND_CACHE_SIZE || "512", 10),
);

const DEBUG_FLAGS = new Set(
  (process.env.TUNNEL_DEBUG || "events,timing")
    .split(",")
    .map((flag) => flag.trim().toLowerCase())
    .filter(Boolean),
);

const CONNECT_TIMEOUT_MS = Number.parseInt(
  process.env.CONNECT_TIMEOUT_MS || "15000",
  10,
);

const bot = new TelegramBot(process.env.EXTERNAL_BOT_TOKEN, {
  polling: true,
  baseApiUrl: "https://tapi.bale.ai",
});

const connections = new Map();

function debugEnabled(flag) {
  return (
    DEBUG_FLAGS.has("all") || DEBUG_FLAGS.has("*") || DEBUG_FLAGS.has(flag)
  );
}

function logDebug(flag, message) {
  if (debugEnabled(flag)) {
    console.log(`[${flag}] ${message}`);
  }
}

function logTiming(label, startedAt, extra = "") {
  if (debugEnabled("timing")) {
    const elapsedMs = performance.now() - startedAt;
    const suffix = extra ? ` ${extra}` : "";
    console.log(`[timing] ${label} took ${elapsedMs.toFixed(1)}ms${suffix}`);
  }
}

function connectionKey(chatId, cid) {
  return `${chatId}:${cid}`;
}

function encodePayload(payload) {
  return JSON.stringify({
    v: PROTOCOL_VERSION,
    type: MESSAGE_TYPE,
    from: MESSAGE_FROM_SERVER,
    ...payload,
  });
}

async function sendPayload(chatId, payload) {
  const startedAt = performance.now();
  try {
    logDebug(
      "events",
      `send payload kind=${payload.kind} cid=${payload.cid} seq=${payload.seq || ""} last_seq=${payload.last_seq || ""}`,
    );
    await bot.sendMessage(chatId, encodePayload(payload));
    logTiming(
      "sendMessage",
      startedAt,
      `kind=${payload.kind} cid=${payload.cid}`,
    );
  } catch (error) {
    console.error(
      `sendMessage failed for kind=${payload.kind} cid=${payload.cid}:`,
      error.message,
    );
    throw error;
  }
}

async function sendDocumentPayload(chatId, payload, buffer) {
  const caption = encodePayload(payload);
  const filePath = path.join(
    os.tmpdir(),
    `bale-tunnel-${crypto.randomUUID()}.bin`,
  );
  await fsp.writeFile(filePath, buffer);
  try {
    const startedAt = performance.now();
    logDebug(
      "files",
      `sending data_file cid=${payload.cid} seq=${payload.seq} size=${buffer.length}`,
    );
    await bot.sendDocument(chatId, filePath, { caption });
    logTiming(
      "sendDocument",
      startedAt,
      `cid=${payload.cid} seq=${payload.seq} size=${buffer.length}`,
    );
  } finally {
    await fsp.unlink(filePath).catch(() => {});
  }
}

// ====================== RESEND SUPPORT ======================

function cacheSentFrame(state, seq, data) {
  state.sentFrames.set(seq, Buffer.from(data));
  // Keep only most recent RESEND_CACHE_SIZE frames (LRU)
  if (state.sentFrames.size > RESEND_CACHE_SIZE) {
    const firstKey = state.sentFrames.keys().next().value;
    state.sentFrames.delete(firstKey);
  }
}

async function resendCachedFrame(state, seq) {
  const data = state.sentFrames.get(seq);
  if (!data) {
    logDebug("resend", `missing resend cache cid=${state.cid} seq=${seq}`);
    return;
  }

  logDebug(
    "resend",
    `resend frame cid=${state.cid} seq=${seq} size=${data.length}`,
  );

  const payload = {
    kind: data.length >= ATTACHMENT_THRESHOLD_BYTES ? "data_file" : "data",
    cid: state.cid,
    seq: seq,
    ...(data.length >= ATTACHMENT_THRESHOLD_BYTES
      ? { size: data.length }
      : { data: data.toString("base64") }),
  };

  // CRITICAL: Resend gets PRIORITY - inserted as FIRST item in queue
  // We bypass normal queue for resends to send as soon as possible
  try {
    if (data.length >= ATTACHMENT_THRESHOLD_BYTES) {
      await sendDocumentPayload(state.chatId, payload, data);
    } else {
      await sendPayload(state.chatId, payload);
    }
    logDebug("resend", `resend completed cid=${state.cid} seq=${seq}`);
  } catch (error) {
    console.error(`Resend failed cid=${state.cid} seq=${seq}:`, error.message);
  }
}

// ====================== STATE MANAGEMENT ======================

function createState(chatId, cid, host, port) {
  const socket = net.createConnection({ host, port });
  const state = {
    key: connectionKey(chatId, cid),
    chatId,
    cid,
    host,
    port,
    socket,
    connected: false,
    closed: false,
    closeSent: false,
    sendSeq: 0,
    recvSeq: 0,
    recvBuffer: new Map(),
    sentFrames: new Map(), // ← Added for resend cache
    resendRequested: new Set(), // ← Added to avoid duplicate resend requests
    sendQueue: Promise.resolve(),
    sendBuffer: Buffer.alloc(0),
    sendBufferStartedAt: null,
    flushing: false,
    flushTimer: null,
    writeBlocked: false,
    connectTimer: null,
    remoteCloseReason: null,
    remoteLastSeq: null,
  };

  connections.set(state.key, state);

  logDebug("events", `open ${cid} -> ${host}:${port}`);

  state.connectTimer = setTimeout(() => {
    if (state.connected || state.closed) return;
    sendPayload(chatId, {
      kind: "open_error",
      cid,
      error: "connect_timeout",
    }).catch(() => {});
    closeState(state, "connect_timeout", false);
  }, CONNECT_TIMEOUT_MS);

  socket.on("connect", () => {
    if (state.closed) return;
    clearTimeout(state.connectTimer);
    state.connected = true;
    logDebug("events", `opened ${state.cid} -> ${state.host}:${state.port}`);
    queuePayload(state, { kind: "opened", cid: state.cid });
    flushPendingWrites(state);
  });

  socket.on("data", (buffer) => {
    if (state.closed) return;
    appendOutboundData(state, buffer);
  });

  socket.on("error", (error) => {
    if (state.closed) return;
    const reason = normalizeSocketError(error);
    console.error(
      `[socket error] ${state.cid} ${state.host}:${state.port} -> ${reason}`,
    );
    if (!state.connected) {
      queuePayload(state, {
        kind: "open_error",
        cid: state.cid,
        error: reason,
      });
      closeState(state, reason, false);
      return;
    }
    closeState(state, reason, true);
  });

  socket.on("close", () => {
    if (state.closed) return;
    closeState(state, "remote_closed", true);
  });

  return state;
}

function queueOperation(state, operation, allowWhenClosed = false) {
  logDebug("events", `queue op cid=${state.cid} sendSeq=${state.sendSeq}`);
  state.sendQueue = state.sendQueue
    .then(() => {
      if (state.closed && !allowWhenClosed) {
        logDebug("events", `skip queued op cid=${state.cid} because closed`);
        return;
      }
      return operation();
    })
    .catch((error) => {
      console.error("send payload error", error.message);
    });
  return state.sendQueue;
}

function queuePayload(state, payload, allowWhenClosed = false) {
  return queueOperation(
    state,
    () => sendPayload(state.chatId, payload),
    allowWhenClosed,
  );
}

function queueDocument(state, payload, buffer) {
  return queueOperation(state, () =>
    sendDocumentPayload(state.chatId, payload, buffer),
  );
}

// ====================== BUFFER & SEND LOGIC ======================

function queueBufferTransport(state, buffer) {
  const seq = state.sendSeq;
  cacheSentFrame(state, seq, buffer); // Cache before sending

  logDebug(
    "buffer",
    `queue buffer cid=${state.cid} seq=${seq} size=${buffer.length} mode=${
      buffer.length >= ATTACHMENT_THRESHOLD_BYTES ? "file" : "inline"
    }`,
  );

  if (buffer.length >= ATTACHMENT_THRESHOLD_BYTES) {
    queueDocument(
      state,
      {
        kind: "data_file",
        cid: state.cid,
        seq: seq,
        size: buffer.length,
      },
      buffer,
    );
  } else {
    for (
      let offset = 0;
      offset < buffer.length;
      offset += MESSAGE_CHUNK_BYTES
    ) {
      const chunk = buffer.subarray(offset, offset + MESSAGE_CHUNK_BYTES);
      const chunkSeq = state.sendSeq;
      cacheSentFrame(state, chunkSeq, chunk);

      queuePayload(state, {
        kind: "data",
        cid: state.cid,
        seq: chunkSeq,
        data: chunk.toString("base64"),
      });
      state.sendSeq += 1;
    }
    return; // already incremented inside loop
  }

  state.sendSeq += 1;
}

function scheduleFlush(state) {
  if (state.flushTimer || state.closed) return;
  logDebug(
    "buffer",
    `schedule flush cid=${state.cid} after=${SEND_FLUSH_MS}ms`,
  );
  state.flushTimer = setTimeout(() => {
    state.flushTimer = null;
    logDebug("buffer", `run flush cid=${state.cid}`);
    flushOutboundBuffer(state);
  }, SEND_FLUSH_MS);
}

function appendOutboundData(state, buffer) {
  if (state.closed || !buffer.length) return;

  state.sendBuffer = Buffer.concat([state.sendBuffer, buffer]);
  if (!state.sendBufferStartedAt) {
    state.sendBufferStartedAt = performance.now();
  }

  logDebug(
    "buffer",
    `append outbound cid=${state.cid} add=${buffer.length} buffered=${state.sendBuffer.length}`,
  );

  if (state.sendBuffer.length >= ATTACHMENT_THRESHOLD_BYTES) {
    if (state.flushTimer) {
      clearTimeout(state.flushTimer);
      state.flushTimer = null;
    }
    flushOutboundBuffer(state);
    return;
  }
  scheduleFlush(state);
}

function flushOutboundBuffer(state) {
  if (state.flushing || state.closed || !state.sendBuffer.length) return;

  state.flushing = true;
  logDebug(
    "buffer",
    `flush outbound start cid=${state.cid} buffered=${state.sendBuffer.length}`,
  );

  while (state.sendBuffer.length) {
    const chunk = Buffer.from(
      state.sendBuffer.subarray(0, ATTACHMENT_MAX_BYTES),
    );
    state.sendBuffer = Buffer.from(state.sendBuffer.subarray(chunk.length));

    logDebug(
      "buffer",
      `flush outbound chunk cid=${state.cid} chunk=${chunk.length} remaining=${state.sendBuffer.length}`,
    );

    if (state.sendBufferStartedAt) {
      logTiming(
        "buffer_wait",
        state.sendBufferStartedAt,
        `cid=${state.cid} chunk=${chunk.length}`,
      );
    }
    state.sendBufferStartedAt = state.sendBuffer.length
      ? performance.now()
      : null;

    queueBufferTransport(state, chunk);
  }

  state.flushing = false;
  logDebug("buffer", `flush outbound done cid=${state.cid}`);
}

// ====================== CLOSE & RESEND HANDLING ======================

function clearState(state) {
  connections.delete(state.key);
  clearTimeout(state.connectTimer);
  clearTimeout(state.flushTimer);
}

function closeState(state, reason, notifyRemote) {
  if (state.closed) return;

  logDebug(
    "close",
    `close cid=${state.cid} reason=${reason} notifyRemote=${notifyRemote} ` +
      `sendSeq=${state.sendSeq} recvSeq=${state.recvSeq}`,
  );

  flushOutboundBuffer(state);
  state.closed = true;
  clearState(state);

  if (notifyRemote && !state.closeSent) {
    state.closeSent = true;
    queuePayload(
      state,
      {
        kind: "close",
        cid: state.cid,
        reason,
        last_seq: state.sendSeq - 1,
      },
      true,
    );
  }

  if (!state.socket.destroyed) {
    state.socket.destroy();
  }
}

function flushPendingWrites(state) {
  if (state.closed || !state.connected || state.writeBlocked) return;

  logDebug(
    "events",
    `flush writes start cid=${state.cid} recvSeq=${state.recvSeq} ` +
      `buffered=${Array.from(state.recvBuffer.keys()).slice(0, 5).join(",")}`,
  );

  while (state.recvBuffer.has(state.recvSeq)) {
    const chunk = state.recvBuffer.get(state.recvSeq);
    state.recvBuffer.delete(state.recvSeq);
    const currentSeq = state.recvSeq;
    state.recvSeq += 1;

    logDebug(
      "events",
      `socket write cid=${state.cid} seq=${currentSeq} size=${chunk.length}`,
    );

    const writable = state.socket.write(chunk);
    if (!writable) {
      state.writeBlocked = true;
      state.socket.once("drain", () => {
        state.writeBlocked = false;
        flushPendingWrites(state);
      });
      return;
    }
  }

  maybeFinishRemoteClose(state);
}

function maybeFinishRemoteClose(state) {
  if (state.closed || state.remoteCloseReason === null || state.writeBlocked)
    return;

  logDebug(
    "close",
    `maybe close check cid=${state.cid} recvSeq=${state.recvSeq} last_seq=${state.remoteLastSeq}`,
  );

  if (state.recvSeq > state.remoteLastSeq) {
    closeState(state, state.remoteCloseReason, false);
  } else {
    requestResend(state, state.recvSeq, "close_gap");
  }
}

async function requestResend(state, seq, reason) {
  if (state.closed || seq < 0 || state.resendRequested.has(seq)) return;

  state.resendRequested.add(seq);
  logDebug(
    "resend",
    `request resend cid=${state.cid} seq=${seq} reason=${reason}`,
  );

  await queuePayload(state, {
    kind: "resend_request",
    cid: state.cid,
    seq: seq,
    reason: reason,
  });
}

// ====================== MESSAGE HANDLERS ======================

function normalizeSocketError(error) {
  const code = String(
    (error && (error.code || error.message)) || "socket_error",
  )
    .trim()
    .toUpperCase();
  switch (code) {
    case "ECONNREFUSED":
      return "connection_refused";
    case "ETIMEDOUT":
    case "ESOCKETTIMEDOUT":
      return "connect_timeout";
    case "ENETUNREACH":
      return "network_unreachable";
    case "EHOSTUNREACH":
    case "ENOTFOUND":
    case "EAI_AGAIN":
      return "host_unreachable";
    default:
      return String((error && (error.code || error.message)) || "socket_error");
  }
}

function handleOpen(msg, payload) {
  const cid = payload.cid;
  const host = payload.host;
  const port = Number.parseInt(payload.port, 10);

  if (!cid || !host || !Number.isInteger(port) || port < 1 || port > 65535) {
    sendPayload(msg.chat.id, {
      kind: "open_error",
      cid,
      error: "invalid_target",
    }).catch(() => {});
    return;
  }

  const key = connectionKey(msg.chat.id, cid);
  const existing = connections.get(key);
  if (existing) closeState(existing, "replaced", false);

  createState(msg.chat.id, cid, host, port);
}

function handleData(msg, payload, chunk) {
  const state = connections.get(connectionKey(msg.chat.id, payload.cid));
  if (!state || state.closed) return;

  try {
    const seq = Number.parseInt(payload.seq, 10);
    if (!Number.isInteger(seq) || seq < 0) return;

    logDebug(
      "events",
      `recv data cid=${payload.cid} seq=${seq} size=${chunk.length}`,
    );

    state.resendRequested.delete(seq); // Clear resend flag on successful receive
    state.recvBuffer.set(seq, chunk);
    flushPendingWrites(state);
  } catch (error) {
    console.error("invalid data payload", error.message);
  }
}

function handleClose(msg, payload) {
  const state = connections.get(connectionKey(msg.chat.id, payload.cid));
  if (!state) return;

  state.remoteCloseReason = payload.reason || "client_closed";
  const parsedLastSeq = Number.parseInt(payload.last_seq, 10);
  state.remoteLastSeq = Number.isInteger(parsedLastSeq)
    ? parsedLastSeq
    : state.recvSeq - 1;

  logDebug(
    "close",
    `recv close cid=${payload.cid} reason=${state.remoteCloseReason} ` +
      `last_seq=${state.remoteLastSeq} recvSeq=${state.recvSeq}`,
  );

  maybeFinishRemoteClose(state);
}

function extractPayload(msg) {
  if (msg.text) {
    try {
      return JSON.parse(msg.text);
    } catch {
      return null;
    }
  }
  if (msg.document && msg.caption) {
    try {
      return JSON.parse(msg.caption);
    } catch {
      return null;
    }
  }
  return null;
}

async function readDocumentBuffer(msg) {
  const startedAt = performance.now();
  const filePath = await bot.downloadFile(msg.document.file_id, os.tmpdir());
  try {
    const buffer = await fsp.readFile(filePath);
    logTiming(
      "downloadFile",
      startedAt,
      `file_id=${msg.document.file_id} size=${buffer.length}`,
    );
    return buffer;
  } finally {
    await fsp.unlink(filePath).catch(() => {});
  }
}

// ====================== MAIN MESSAGE HANDLER ======================

bot.on("message", async (msg) => {
  if (!isTunnelMessageCandidate(msg)) return;

  const payload = extractPayload(msg);
  if (
    !payload ||
    payload.type !== MESSAGE_TYPE ||
    payload.v !== PROTOCOL_VERSION ||
    payload.from !== MESSAGE_FROM_CLIENT
  ) {
    return;
  }

  logDebug(
    "events",
    `incoming kind=${payload.kind} cid=${payload.cid} seq=${payload.seq} ` +
      `hasDocument=${Boolean(msg.document)}`,
  );

  if (payload.kind === "open") {
    await handleOpen(msg, payload);
    return;
  }

  if (payload.kind === "ping") {
    await sendPayload(msg.chat.id, { kind: "pong", ping_id: payload.ping_id });
    return;
  }

  // ==================== RESEND REQUEST HANDLING ====================
  if (payload.kind === "resend_request") {
    const state = connections.get(connectionKey(msg.chat.id, payload.cid));
    if (!state || state.closed) return;

    try {
      const seq = Number.parseInt(payload.seq, 10);
      if (!Number.isInteger(seq) || seq < 0) return;

      logDebug(
        "resend",
        `received resend_request cid=${payload.cid} seq=${seq} reason=${payload.reason}`,
      );
      await resendCachedFrame(state, seq);
    } catch (error) {
      console.error("resend_request handling error", error.message);
    }
    return;
  }

  if (payload.kind === "data") {
    handleData(msg, payload, Buffer.from(payload.data, "base64"));
    return;
  }

  if (payload.kind === "data_file") {
    const state = connections.get(connectionKey(msg.chat.id, payload.cid));
    if (!state || state.closed) return;

    try {
      logDebug("files", `recv data_file cid=${payload.cid} seq=${payload.seq}`);
      const buffer = await readDocumentBuffer(msg);
      if (state.closed) return;

      logDebug(
        "files",
        `downloaded data_file cid=${payload.cid} seq=${payload.seq} size=${buffer.length}`,
      );
      handleData(msg, payload, buffer);
    } catch (error) {
      console.error("document download failed", error.message);
    }
    return;
  }

  if (payload.kind === "close") {
    handleClose(msg, payload);
  }
});

function isTunnelMessageCandidate(msg) {
  return Boolean(msg.text || (msg.document && msg.caption));
}

console.log("Bale Tunnel Server (Node.js) started with resend support");

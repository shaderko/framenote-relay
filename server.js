/**
 * FrameNote Relay
 *
 * A lightweight WebSocket relay + HTTP tunnel that lets two FrameNote
 * instances collaborate across the internet.
 *
 * ── How it works ───────────────────────────────────────────────────
 *
 * 1. HOST connects to the relay via WebSocket and registers a 6-digit code.
 * 2. JOINER connects via WebSocket with the same code.
 * 3. For control messages (sync, marks, events) both sides send JSON
 *    over their WebSocket — the relay forwards between them.
 * 4. For video streaming, the joiner makes HTTP range requests to the
 *    relay, which tunnels them over the host's WebSocket and streams
 *    the response back as HTTP.
 *
 * ── WebSocket protocol (JSON text frames) ──────────────────────────
 *
 * Host → Relay:
 *   {"type":"register","code":"123456","token":"abc","hostName":"Mac","videoName":"rec.mp4"}
 *   {"type":"peer-join-response","peerId":"uuid","session":{...}}
 *   {"type":"http-response","id":"r1","status":206,"headers":{...}}
 *     → followed by a binary frame with the body (if any)
 *   {"type":"forward","payload":{...}}  — control message to joiner
 *   {"type":"event","payload":{...}}    — event from host
 *
 * Relay → Host:
 *   {"type":"registered"}
 *   {"type":"peer-join","peerId":"uuid","displayName":"Bob"}
 *   {"type":"http-request","id":"r1","method":"GET","path":"/...","headers":{...}}
 *   {"type":"forward","payload":{...}}  — control message from joiner
 *
 * Joiner → Relay:
 *   {"type":"join","code":"123456","peerId":"uuid","displayName":"Bob"}
 *   {"type":"forward","payload":{...}}  — control message to host
 *   {"type":"leave"}
 *
 * Relay → Joiner:
 *   {"type":"joined","session":{...}}
 *   {"type":"forward","payload":{...}}  — control message from host
 *   {"type":"peer-left"}
 *
 * ── HTTP tunnel ────────────────────────────────────────────────────
 *
 * The joiner's <video> element makes requests to:
 *   GET /video/<token>
 *   Range: bytes=<start>-<end>
 *
 * The relay converts this into a WS http-request message to the host,
 * receives the http-response + binary body, and returns a proper HTTP
 * response to the joiner's <video> element.
 */

import http from "node:http";
import { WebSocketServer } from "ws";
import { randomUUID } from "node:crypto";

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

const PORT = parseInt(process.env.PORT || "3780", 10);
const HOST = process.env.HOST || "0.0.0.0";
const CODE_LENGTH = 6;
// Keep any one media send short enough that playback-control polling is not
// trapped behind a multi-second upload on a slower host connection.
const MAX_MEDIA_CHUNK = 512 * 1024;
const HEARTBEAT_INTERVAL_MS = 15_000;

// ---------------------------------------------------------------------------
// State
// ---------------------------------------------------------------------------

/**
 * Sessions keyed by 6-digit code.
 * @type {Map<string, {host: WebSocket|null, token: string, hostName: string, videoName: string, joiner: WebSocket|null}>}
 */
const sessions = new Map();

/**
 * Pending HTTP tunnel requests — when we send an http-request to the host, we
 * store the response callback here until the host replies.
 * @type {Map<string, {resolve: Function, reject: Function, chunks: Buffer[], headers: object|null, status: number|null}>}
 */
const pendingHttp = new Map();

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function generateCode() {
  let code;
  do {
    code = String(Math.floor(100000 + Math.random() * 900000));
  } while (sessions.has(code));
  return code;
}

function send(ws, data) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(data));
    return true;
  }
  return false;
}

function getSessionByToken(token) {
  for (const session of sessions.values()) {
    if (session.token === token) return session;
  }
  return null;
}

function releaseTunnelSlot(pending) {
  const session = pending.session;
  if (!session) return;
  session.requestQueue = session.requestQueue.filter((id) => id !== pending.id);
  if (session.inFlight === pending.id) session.inFlight = null;
  dispatchNextTunnelRequest(session);
}

function dispatchNextTunnelRequest(session) {
  if (session.inFlight || !session.host || session.host.readyState !== 1) return;
  while (session.requestQueue.length > 0) {
    let index = session.requestQueue.findIndex((id) => {
      const pending = pendingHttp.get(id);
      return pending && !pending.isMedia;
    });
    const mediaIndex = session.requestQueue.findIndex((id) => pendingHttp.get(id)?.isMedia);
    if (mediaIndex >= 0 && (index < 0 || session.controlSinceMedia >= 4)) index = mediaIndex;
    if (index < 0) index = 0;
    const [requestId] = session.requestQueue.splice(index, 1);
    const pending = pendingHttp.get(requestId);
    if (!pending) continue;
    session.inFlight = requestId;
    session.controlSinceMedia = pending.isMedia ? 0 : session.controlSinceMedia + 1;
    if (send(session.host, pending.message)) return;
    session.inFlight = null;
    pendingHttp.delete(requestId);
    clearTimeout(pending.timer);
    pending.reject(new Error("Host is not connected"));
  }
}

// ---------------------------------------------------------------------------
// WebSocket handler
// ---------------------------------------------------------------------------

function handleWebSocket(ws, req) {
  let role = null; // "host" | "joiner"
  let code = null;
  let peerId = null;
  let binaryResponseId = null;
  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw, isBinary) => {
    if (isBinary) {
      const pending = binaryResponseId
        ? pendingHttp.get(binaryResponseId)
        : null;
      if (!pending || pending.host !== ws) return;
      pending.chunks.push(Buffer.from(raw));
      const received = pending.chunks.reduce((sum, chunk) => sum + chunk.length, 0);
      if (received === pending.expectedLength) {
        binaryResponseId = null;
        finishHttpResponse(pending);
      } else if (received > pending.expectedLength) {
        binaryResponseId = null;
        failHttpResponse(pending, "Host sent more bytes than declared");
      }
      return;
    }

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    switch (msg.type) {
      // ── Host registration ──────────────────────────────────────
      case "register": {
        if (role !== null) return;
        const regCode = String(msg.code || "");
        if (!regCode || regCode.length !== CODE_LENGTH) {
          send(ws, { type: "error", message: "Invalid code." });
          return;
        }
        if (sessions.has(regCode)) {
          send(ws, { type: "error", message: "Code already in use." });
          return;
        }
        code = regCode;
        role = "host";
        sessions.set(code, {
          host: ws,
          token: msg.token || randomUUID(),
          hostName: msg.hostName || "Host",
          videoName: msg.videoName || "Untitled",
          joiner: null,
          requestQueue: [],
          inFlight: null,
          controlSinceMedia: 0,
        });
        send(ws, { type: "registered", code });
        console.log(`[host] Registered session ${code}`);
        break;
      }

      // ── Joiner joining ─────────────────────────────────────────
      case "join": {
        if (role !== null) return;
        const joinCode = String(msg.code || "");
        const session = sessions.get(joinCode);
        if (!session || !session.host) {
          send(ws, {
            type: "error",
            message: "Session not found.",
          });
          return;
        }
        code = joinCode;
        role = "joiner";
        peerId = msg.peerId || randomUUID();
        session.joiner = ws;

        // Notify host about the joining peer
        send(session.host, {
          type: "peer-join",
          peerId,
          displayName: msg.displayName || "Guest",
        });

        console.log(`[joiner] ${msg.displayName || "Guest"} joined ${code}`);
        break;
      }

      // ── Host confirms a joiner (sends back session data) ──────
      case "peer-join-response": {
        if (role !== "host" || !code) return;
        const session = sessions.get(code);
        if (!session || !session.joiner) return;
        send(session.joiner, {
          type: "joined",
          session: msg.session,
        });
        console.log(`[host] Accepted peer ${msg.peerId} into ${code}`);
        break;
      }

      // ── HTTP response from host (video tunnel) ────────────────
      case "http-response": {
        if (role !== "host" || !code) return;
        const pending = pendingHttp.get(msg.id);
        if (!pending) return;
        pending.status = msg.status;
        pending.headers = msg.headers || {};
        if (msg.body) {
          // Body included inline (base64) — small responses
          pending.chunks.push(Buffer.from(msg.body, "base64"));
          finishHttpResponse(pending);
        } else if (msg.bodyLength) {
          // Body follows as binary frame(s)
          const bodyLength = Number(msg.bodyLength);
          if (!Number.isSafeInteger(bodyLength) || bodyLength <= 0 || bodyLength > MAX_MEDIA_CHUNK) {
            failHttpResponse(pending, "Host declared an invalid response body length");
            return;
          }
          if (binaryResponseId !== null) {
            failHttpResponse(pending, "Host interleaved binary response bodies");
            return;
          }
          pending.expectedLength = bodyLength;
          binaryResponseId = pending.id;
        } else {
          finishHttpResponse(pending);
        }
        break;
      }

      // ── Forwarded control messages ────────────────────────────
      case "forward":
      case "event": {
        if (!code) return;
        const session = sessions.get(code);
        if (!session) return;
        const target =
          role === "host"
            ? session.joiner
            : role === "joiner"
              ? session.host
              : null;
        if (target) {
          send(target, msg);
        }
        break;
      }

      // ── Joiner leaving ─────────────────────────────────────────
      case "leave": {
        if (role !== "joiner" || !code) return;
        const session = sessions.get(code);
        if (session && session.host) {
          send(session.host, { type: "peer-left", peerId });
        }
        cleanup();
        break;
      }

      default:
        break;
    }
  });

  function finishHttpResponse(pending) {
    clearTimeout(pending.timer);
    const body = Buffer.concat(pending.chunks);
    pending.resolve({
      status: pending.status || 200,
      headers: pending.headers || {},
      body,
      method: pending.method,
    });
    pendingHttp.delete(pending.id);
    releaseTunnelSlot(pending);
  }

  function failHttpResponse(pending, message) {
    clearTimeout(pending.timer);
    pendingHttp.delete(pending.id);
    releaseTunnelSlot(pending);
    pending.reject(new Error(message));
  }

  function cleanup() {
    for (const pending of pendingHttp.values()) {
      if (pending.host === ws) {
        failHttpResponse(pending, "Host disconnected");
      }
    }
    if (code) {
      const session = sessions.get(code);
      if (session) {
        if (role === "host") {
          session.host = null;
          if (session.joiner) {
            send(session.joiner, { type: "host-disconnected" });
          }
          sessions.delete(code);
          console.log(`[host] Session ${code} ended`);
        } else if (role === "joiner") {
          session.joiner = null;
          // Keep session alive — host stays, joiner may reconnect
        }
      }
    }
  }

  ws.on("close", cleanup);
  ws.on("error", cleanup);
}

// ---------------------------------------------------------------------------
// HTTP tunnel — generic request forwarding
// ---------------------------------------------------------------------------

/**
 * Sends an HTTP request to the host via WebSocket and waits for the response.
 * @param {object} session - The relay session (has host WebSocket)
 * @param {string} method - HTTP method
 * @param {string} path - Full path including query string
 * @param {object} headers - Request headers
 * @param {Buffer|null} body - Request body (already read)
 * @returns {Promise<{status: number, headers: object, body: string}>}
 */
function tunnelRequest(session, method, path, headers, body) {
  const requestId = randomUUID();
  const pending = {
    id: requestId,
    resolve: null,
    reject: null,
    chunks: [],
    headers: null,
    status: null,
    expectedLength: null,
    timer: null,
    host: session.host,
    method,
    session,
    isMedia: /\/session\/[^/]+\/(media|mix)(?:\?|$)/.test(path),
    message: null,
  };

  const promise = new Promise((resolve, reject) => {
    pending.resolve = resolve;
    pending.reject = reject;
  });

  pending.timer = setTimeout(() => {
    pendingHttp.delete(requestId);
    releaseTunnelSlot(pending);
    if (pending.reject) {
      pending.reject(new Error("Host did not respond in time"));
    }
  }, 60000);

  pendingHttp.set(requestId, pending);

  const forwardHeaders = {};
  for (const [key, value] of Object.entries(headers)) {
    if (["host", "connection", "upgrade"].includes(key)) continue;
    forwardHeaders[key] = value;
  }

  pending.message = {
    type: "http-request",
    id: requestId,
    method,
    path,
    headers: forwardHeaders,
    body: body && body.length > 0 ? body.toString("base64") : null,
  };
  session.requestQueue.push(requestId);
  dispatchNextTunnelRequest(session);

  return promise.then((result) => {
    clearTimeout(pending.timer);
    return result;
  }).catch((err) => {
    clearTimeout(pending.timer);
    pendingHttp.delete(requestId);
    throw err;
  });
}

function writeHttpResponse(res, result) {
  const status = result.status;
  const headers = result.headers || {};
  const body = result.body;

  const responseHeaders = {
    "Access-Control-Allow-Origin": "*",
  };
  const passthrough = [
    "content-type", "content-length", "content-range", "accept-ranges",
    "content-encoding", "cache-control", "etag", "last-modified",
  ];
  for (const [k, v] of Object.entries(headers)) {
    const lower = k.toLowerCase();
    if (passthrough.includes(lower)) {
      responseHeaders[k] = v;
    }
  }

  // The relay has the complete bounded body at this point. Its actual byte
  // length is authoritative; never forward a stale or decompressed length.
  if (result.method !== "HEAD") {
    responseHeaders["Content-Length"] = String(body?.length || 0);
  }

  if (body && body.length > 0) {
    res.writeHead(status, responseHeaders);
    res.end(body);
  } else {
    res.writeHead(status, responseHeaders);
    res.end();
  }
}

function boundedMediaRange(value) {
  if (!value) return `bytes=0-${MAX_MEDIA_CHUNK - 1}`;
  const match = /^bytes=(\d*)-(\d*)$/i.exec(String(value).trim());
  if (!match) return value;
  const [, rawStart, rawEnd] = match;
  if (!rawStart) {
    const suffix = Math.max(1, Math.min(Number(rawEnd) || 1, MAX_MEDIA_CHUNK));
    return `bytes=-${suffix}`;
  }
  const start = Number(rawStart);
  if (!Number.isSafeInteger(start) || start < 0) return value;
  const requestedEnd = rawEnd ? Number(rawEnd) : Number.MAX_SAFE_INTEGER;
  const end = Math.min(requestedEnd, start + MAX_MEDIA_CHUNK - 1);
  return `bytes=${start}-${end}`;
}

/**
 * Reads the full request body into a Buffer.
 * Handles both async iteration and event-based streaming.
 */
function readBody(req) {
  return new Promise((resolve) => {
    if (req.method === "GET" || req.method === "HEAD") {
      resolve(null);
      return;
    }
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => resolve(Buffer.concat(chunks)));
  });
}

async function handleHttp(req, res) {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const parts = url.pathname.split("/").filter(Boolean);
  let session = null;
  let body = null;

  if (parts.length >= 1 && parts[0] === "join") {
    // POST /join — look up session by code from the request body
    if (req.method !== "POST") {
      res.writeHead(405);
      res.end("Method not allowed");
      return;
    }
    body = await readBody(req);
    if (!body) {
      res.writeHead(400);
      res.end(JSON.stringify({ error: "Request body is required" }));
      return;
    }
    let parsed;
    try {
      parsed = JSON.parse(body.toString());
    } catch {
      res.writeHead(400);
      res.end(JSON.stringify({ error: "Invalid JSON in request body" }));
      return;
    }
    const code = String(parsed.code || "");
    session = sessions.get(code);
    if (!session || !session.host) {
      res.writeHead(404);
      res.end(JSON.stringify({ error: "Session not found" }));
      return;
    }
  } else if (parts.length >= 2 && parts[0] === "session") {
    // /session/{token}/...
    const token = parts[1];
    session = getSessionByToken(token);
  } else {
    res.writeHead(404);
    res.end("Not found");
    return;
  }

  if (!session || !session.host) {
    res.writeHead(404);
    res.end("Session or host not found");
    return;
  }

  // Read body if not already read (for non-/join POST requests like events)
  if (!body) {
    body = await readBody(req);
  }

  try {
    const path = url.pathname + (url.search || "");
    const tunnelHeaders = { ...req.headers };
    if (
      req.method === "GET" &&
      parts.length === 3 &&
      parts[0] === "session" &&
      parts[2] === "media"
    ) {
      tunnelHeaders.range = boundedMediaRange(tunnelHeaders.range);
    }
    const result = await tunnelRequest(
      session,
      req.method || "GET",
      path,
      tunnelHeaders,
      body,
    );
    writeHttpResponse(res, result);
  } catch (err) {
    res.writeHead(502);
    res.end("Tunnel error: " + err.message);
  }
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

const server = http.createServer((req, res) => {
  // CORS headers for the webview
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, Range");

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  handleHttp(req, res);
});

const wss = new WebSocketServer({ server, maxPayload: 4 * 1024 * 1024 });

wss.on("connection", handleWebSocket);

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_INTERVAL_MS);
heartbeat.unref();
wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, HOST, () => {
  console.log(`FrameNote Relay running on ${HOST}:${PORT}`);
  console.log(`WebSocket: ws://${HOST}:${PORT}/ws`);
  console.log(`HTTP tunnel: http://${HOST}:${PORT}/video/<token>`);
});

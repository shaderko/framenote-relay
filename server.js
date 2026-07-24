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
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function getSessionByToken(token) {
  for (const session of sessions.values()) {
    if (session.token === token) return session;
  }
  return null;
}

// ---------------------------------------------------------------------------
// WebSocket handler
// ---------------------------------------------------------------------------

function handleWebSocket(ws, req) {
  let role = null; // "host" | "joiner"
  let code = null;
  let peerId = null;

  ws.on("message", (raw, isBinary) => {
    // Binary frames are always HTTP response bodies (sent right after a
    // http-response text frame).
    if (isBinary) {
      const pending = [...pendingHttp.values()].find((p) => p.expectingBody);
      if (pending) {
        pending.chunks.push(Buffer.from(raw));
        pending.bodyReceived = true;
        if (
          pending.expectedLength &&
          pending.chunks.reduce((s, c) => s + c.length, 0) >=
            pending.expectedLength
        ) {
          finishHttpResponse(pending);
        } else if (!pending.expectedLength) {
          // If no content-length, finalize after a short delay or on next
          // control frame — handled by end marker.
        }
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
          pending.expectedLength = msg.bodyLength;
          pending.expectingBody = true;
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
    pending.expectingBody = false;
    const body = Buffer.concat(pending.chunks);
    pending.resolve({
      status: pending.status || 200,
      headers: pending.headers || {},
      body,
    });
    pendingHttp.delete(pending.id);
  }

  function cleanup() {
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
 * Tunnels an HTTP request from joiner → relay → host WebSocket → back.
 * Handles any path: /join, /session/{token}/media, /session/{token}/events, etc.
 */
function tunnelRequest(session, req, url) {
  const requestId = randomUUID();
  const pending = {
    id: requestId,
    resolve: null,
    reject: null,
    chunks: [],
    headers: null,
    status: null,
    expectingBody: false,
    expectedLength: null,
    timer: null,
  };

  const promise = new Promise((resolve, reject) => {
    pending.resolve = resolve;
    pending.reject = reject;
  });

  pending.timer = setTimeout(() => {
    pendingHttp.delete(requestId);
    reject(new Error("Host did not respond in time"));
  }, 60000);

  pendingHttp.set(requestId, pending);

  // Collect body for POST/PUT requests
  let body = null;
  const bodyPromise = new Promise((resolve) => {
    if (req.method === "GET" || req.method === "HEAD") {
      resolve(null);
      return;
    }
    const chunks = [];
    req.on("data", (chunk) => chunks.push(chunk));
    req.on("end", () => {
      body = Buffer.concat(chunks);
      resolve(body);
    });
  });

  return bodyPromise.then((body) => {
    const forwardHeaders = {};
    for (const [key, value] of Object.entries(req.headers)) {
      if (["host", "connection", "upgrade"].includes(key)) continue;
      forwardHeaders[key] = value;
    }

    send(session.host, {
      type: "http-request",
      id: requestId,
      method: req.method || "GET",
      path: url.pathname + (url.search || ""),
      headers: forwardHeaders,
      body: body ? body.toString("base64") : null,
    });

    return promise;
  }).then((result) => {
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

  const responseHeaders = {};
  const passthrough = [
    "content-type", "content-length", "content-range", "accept-ranges",
    "cache-control", "etag", "last-modified",
  ];
  for (const [k, v] of Object.entries(headers)) {
    const lower = k.toLowerCase();
    if (passthrough.includes(lower)) {
      responseHeaders[k] = v;
    }
  }
  // Always add CORS headers
  responseHeaders["Access-Control-Allow-Origin"] = "*";

  if (body && body.length > 0) {
    res.writeHead(status, responseHeaders);
    res.end(Buffer.from(body, "base64"));
  } else {
    res.writeHead(status, responseHeaders);
    res.end();
  }
}

async function handleHttp(req, res) {
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const parts = url.pathname.split("/").filter(Boolean);
  let session = null;

  if (parts.length >= 1 && parts[0] === "join") {
    // POST /join — look up session by code from the request body
    if (req.method !== "POST") {
      res.writeHead(405);
      res.end("Method not allowed");
      return;
    }
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    const code = String(body.code || "");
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

  try {
    const result = await tunnelRequest(session, req, url);
    writeHttpResponse(res, result);
  } catch (err) {
    pendingHttp.delete(err.requestId);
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

const wss = new WebSocketServer({ server });

wss.on("connection", handleWebSocket);

server.listen(PORT, HOST, () => {
  console.log(`FrameNote Relay running on ${HOST}:${PORT}`);
  console.log(`WebSocket: ws://${HOST}:${PORT}/ws`);
  console.log(`HTTP tunnel: http://${HOST}:${PORT}/video/<token>`);
});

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
        if (msg.bodyLength) {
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
// HTTP handler — video tunnel
// ---------------------------------------------------------------------------

/**
 * The joiner's <video> element makes byte-range HTTP requests here.
 * The relay tunnels them over the host's WebSocket.
 */
async function handleHttp(req, res) {
  // Parse: GET /video/<token>
  const url = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  const parts = url.pathname.split("/").filter(Boolean);

  if (parts.length < 2 || parts[0] !== "video") {
    res.writeHead(404);
    res.end("Not found");
    return;
  }

  const token = parts[1];
  const session = getSessionByToken(token);

  if (!session || !session.host) {
    res.writeHead(404);
    res.end("Session or host not found");
    return;
  }

  // Build the original path that the host's tiny_http server expects
  // The host serves: /session/{token}/media
  const path = "/session/" + token + "/media";
  const forwardHeaders = {};
  for (const [key, value] of Object.entries(req.headers)) {
    if (["host", "connection", "upgrade"].includes(key)) continue;
    forwardHeaders[key] = value;
  }

  // Send HTTP request to host via WebSocket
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
    bodyReceived: false,
    timer: null,
  };

  const promise = new Promise((resolve, reject) => {
    pending.resolve = resolve;
    pending.reject = reject;
  });

  // Timeout after 30 seconds
  pending.timer = setTimeout(() => {
    pendingHttp.delete(requestId);
    reject(new Error("Host did not respond in time"));
  }, 30000);

  pendingHttp.set(requestId, pending);

  send(session.host, {
    type: "http-request",
    id: requestId,
    method: req.method || "GET",
    path,
    headers: forwardHeaders,
  });

  try {
    const result = await promise;
    clearTimeout(pending.timer);

    const status = result.status;
    const headers = result.headers;
    const body = result.body;

    // Forward response headers to the joiner
    const responseHeaders = {};
    if (headers["content-type"]) responseHeaders["Content-Type"] = headers["content-type"];
    if (headers["content-length"] !== undefined) responseHeaders["Content-Length"] = headers["content-length"];
    if (headers["content-range"]) responseHeaders["Content-Range"] = headers["content-range"];
    if (headers["accept-ranges"]) responseHeaders["Accept-Ranges"] = headers["accept-ranges"];
    // Copy any other relevant headers
    for (const [k, v] of Object.entries(headers)) {
      const lower = k.toLowerCase();
      if (["content-type", "content-length", "content-range", "accept-ranges", "cache-control", "etag", "last-modified"].includes(lower)) {
        responseHeaders[k] = v;
      }
    }

    res.writeHead(status, responseHeaders);
    res.end(body);
  } catch (err) {
    clearTimeout(pending.timer);
    pendingHttp.delete(requestId);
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

import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import net from "node:net";
import { WebSocket } from "ws";

const MAX_MEDIA_CHUNK = 2 * 1024 * 1024;

function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      server.close(() => resolve(address.port));
    });
  });
}

function waitForOutput(child, fragment) {
  return new Promise((resolve, reject) => {
    let output = "";
    const timeout = setTimeout(() => reject(new Error(`Timed out waiting for ${fragment}: ${output}`)), 5_000);
    child.stdout.on("data", (chunk) => {
      output += chunk.toString();
      if (output.includes(fragment)) {
        clearTimeout(timeout);
        resolve();
      }
    });
    child.once("exit", (code) => {
      clearTimeout(timeout);
      reject(new Error(`Relay exited early with ${code}: ${output}`));
    });
  });
}

function registerHost(url, code, token) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const timeout = setTimeout(() => reject(new Error("Host registration timed out")), 5_000);
    ws.once("error", reject);
    ws.once("open", () => {
      ws.send(JSON.stringify({
        type: "register",
        code,
        token,
        hostName: `Host ${code}`,
        videoName: "fixture.mp4",
      }));
    });
    ws.on("message", (raw, isBinary) => {
      if (isBinary) return;
      const message = JSON.parse(raw.toString());
      if (message.type === "registered") {
        clearTimeout(timeout);
        resolve(ws);
      }
    });
  });
}

function handleMediaRequests(ws, fill, binaryDelayMs, onRange) {
  ws.on("message", (raw, isBinary) => {
    if (isBinary) return;
    const message = JSON.parse(raw.toString());
    if (message.type !== "http-request") return;
    const total = MAX_MEDIA_CHUNK + 97;
    if (message.method === "HEAD") {
      ws.send(JSON.stringify({
        type: "http-response",
        id: message.id,
        status: 200,
        headers: {
          "content-type": "video/mp4",
          "content-length": String(total),
          "accept-ranges": "bytes",
        },
        body: "",
      }));
      return;
    }
    const range = String(message.headers.range || "");
    onRange(range);
    const match = /^bytes=(\d+)-(\d+)$/.exec(range);
    assert.ok(match, `expected bounded byte range, got ${range}`);
    const start = Number(match[1]);
    const end = Number(match[2]);
    const body = Buffer.alloc(end - start + 1, fill);
    ws.send(JSON.stringify({
      type: "http-response",
      id: message.id,
      status: 206,
      headers: {
        "content-type": "video/mp4",
        "content-length": String(body.length),
        "content-range": `bytes ${start}-${end}/${total}`,
        "accept-ranges": "bytes",
      },
      bodyLength: body.length,
    }));
    setTimeout(() => ws.send(body), binaryDelayMs);
  });
}

test("keeps simultaneous host binary responses isolated and byte ranges bounded", async (t) => {
  const port = await freePort();
  const child = spawn(process.execPath, ["server.js"], {
    cwd: new URL(".", import.meta.url),
    env: { ...process.env, HOST: "127.0.0.1", PORT: String(port) },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => child.kill("SIGTERM"));
  await waitForOutput(child, "FrameNote Relay running");

  const wsUrl = `ws://127.0.0.1:${port}`;
  const hostA = await registerHost(wsUrl, "120001", "token-a");
  const hostB = await registerHost(wsUrl, "120002", "token-b");
  t.after(() => {
    hostA.close();
    hostB.close();
  });

  let firstRangeResolve;
  const firstRange = new Promise((resolve) => { firstRangeResolve = resolve; });
  handleMediaRequests(hostA, 0x41, 150, (range) => firstRangeResolve(range));
  handleMediaRequests(hostB, 0x42, 10, () => undefined);

  const head = await fetch(`http://127.0.0.1:${port}/session/token-a/media`, { method: "HEAD" });
  assert.equal(head.status, 200);
  assert.equal(head.headers.get("content-length"), String(MAX_MEDIA_CHUNK + 97));
  const responseAPromise = fetch(`http://127.0.0.1:${port}/session/token-a/media`);
  assert.equal(await firstRange, `bytes=0-${MAX_MEDIA_CHUNK - 1}`);
  const responseBPromise = fetch(`http://127.0.0.1:${port}/session/token-b/media`);
  const [responseA, responseB] = await Promise.all([responseAPromise, responseBPromise]);
  assert.equal(responseA.status, 206);
  assert.equal(responseB.status, 206);
  assert.equal(responseA.headers.get("content-length"), String(MAX_MEDIA_CHUNK));
  assert.equal(responseB.headers.get("content-length"), String(MAX_MEDIA_CHUNK));
  const [bodyA, bodyB] = await Promise.all([
    responseA.arrayBuffer(),
    responseB.arrayBuffer(),
  ]);
  assert.equal(new Uint8Array(bodyA)[0], 0x41);
  assert.equal(new Uint8Array(bodyB)[0], 0x42);
  assert.equal(bodyA.byteLength, MAX_MEDIA_CHUNK);
  assert.equal(bodyB.byteLength, MAX_MEDIA_CHUNK);
});

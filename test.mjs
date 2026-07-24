import WebSocket from "ws";

const RELAY = "ws://127.0.0.1:3780/ws";

async function waitForMsg(ws, typeFilter, timeout = 3000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("Timeout")), timeout);
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw.toString());
      if (!typeFilter || msg.type === typeFilter) {
        clearTimeout(timer);
        resolve(msg);
      }
    });
  });
}

async function test() {
  // Connect host
  const host = new WebSocket(RELAY);
  await new Promise((r) => host.on("open", r));
  host.send(JSON.stringify({ type: "register", code: "123456", token: "tok-abc", hostName: "TestHost", videoName: "test.mp4" }));
  const reg = await waitForMsg(host, "registered");
  console.log("✓ Host registered:", reg);

  // Connect joiner
  const joiner = new WebSocket(RELAY);
  await new Promise((r) => joiner.on("open", r));
  joiner.send(JSON.stringify({ type: "join", code: "123456", peerId: "peer-1", displayName: "TestJoiner" }));

  // Host receives peer-join
  const peerJoin = await waitForMsg(host, "peer-join");
  console.log("✓ Host got peer join:", peerJoin);

  // Host sends peer-join-response
  host.send(JSON.stringify({
    type: "peer-join-response",
    peerId: "peer-1",
    session: { token: "tok-abc", videoName: "test.mp4", markdown: "# Hello" }
  }));

  // Joiner receives joined
  const joined = await waitForMsg(joiner, "joined");
  console.log("✓ Joiner joined:", joined);

  // Test forwarding
  joiner.send(JSON.stringify({ type: "forward", payload: { kind: "play" } }));
  const fwd = await waitForMsg(host, "forward");
  console.log("✓ Forwarded message received by host:", fwd);

  // Test leave
  joiner.send(JSON.stringify({ type: "leave", peerId: "peer-1" }));
  const left = await waitForMsg(host, "peer-left");
  console.log("✓ Host got peer-left:", left);

  host.close();
  joiner.close();
  console.log("\n✅ All tests passed!");
}

test().catch((err) => {
  console.error("❌ Test failed:", err);
  process.exit(1);
});

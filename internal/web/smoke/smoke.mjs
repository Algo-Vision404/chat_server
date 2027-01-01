// Protocol-flow smoke test for the browser client's protocol module.
// Runs the exact chat.js that the page loads, in Node, against a live
// server:  node smoke.mjs http://127.0.0.1:8080
import { ChatClient } from "../static/chat.js";

const base = process.argv[2];
if (!base) { console.error("usage: node smoke.mjs <base-url>"); process.exit(2); }
const wsURL = base.replace(/^http/, "ws") + "/v1/ws";
const suffix = Math.random().toString(36).slice(2, 8);
const deadline = setTimeout(() => { console.error("FAIL: timed out"); process.exit(1); }, 30000);

const ok = (msg) => console.log("ok   " + msg);
function check(cond, msg) { if (!cond) { console.error("FAIL " + msg); process.exit(1); } ok(msg); }

async function post(path, body, token) {
  const r = await fetch(base + path, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...(token ? { Authorization: "Bearer " + token } : {}) },
    body: JSON.stringify(body),
  });
  return { status: r.status, data: await r.json().catch(() => null) };
}

function waitFor(pred, what, ms = 5000) {
  return new Promise((resolve, reject) => {
    const t0 = Date.now();
    const iv = setInterval(() => {
      const v = pred();
      if (v) { clearInterval(iv); resolve(v); }
      else if (Date.now() - t0 > ms) { clearInterval(iv); reject(new Error("timed out waiting for " + what)); }
    }, 10);
  });
}

function makeUser(tokens, cursors) {
  const u = { tokens, events: [], frames: [], status: [], readies: 0 };
  u.client = new ChatClient({
    wsURL,
    getToken: async () => tokens.access_token,
    cursors,
    onEvent: (ev) => u.events.push(ev),
    onFrame: (f) => u.frames.push(f),
    onStatus: (s) => u.status.push(s),
    onReady: () => { u.readies++; },
  });
  u.client.start();
  return u;
}

try {
  const a = await post("/v1/auth/signup", { username: "alice_" + suffix, password: "password123" });
  const b = await post("/v1/auth/signup", { username: "bob_" + suffix, password: "password123" });
  check(a.status === 201 && b.status === 201, "signup over REST");

  const bob = makeUser(b.data);
  await waitFor(() => bob.readies === 1, "bob ready");
  const dm = await post("/v1/conversations/dm", { user_id: b.data.user.id }, a.data.access_token);
  check(dm.status === 201 && dm.data.members.length === 1 && dm.data.invited.length === 1, "create DM over REST (bob is only invited)");
  const conv = dm.data.id;
  const inv = await waitFor(() => bob.frames.find((f) => f.type === "invitation" && f.conversation_id === conv), "invitation frame");
  check(inv.invited_by === a.data.user.id, "bob receives the invitation live");
  const acc = await post(`/v1/invitations/${conv}/accept`, {}, b.data.access_token);
  check(acc.status === 200 && acc.data.members.length === 2, "bob accepts; both are members");

  const alice = makeUser(a.data);
  await waitFor(() => alice.readies === 1, "alice ready");
  check(bob.client.userId === b.data.user.id, "ready frame identifies the user (bearer subprotocol auth)");
  await waitFor(() => alice.client.cursor(conv) === 2 && bob.client.cursor(conv) === 2, "initial sync");
  ok("both clients synced history from cursor 0 (2 member_join events)");

  const presence = await waitFor(() => bob.frames.find((f) => f.type === "presence" && f.user_id === a.data.user.id), "presence");
  check(presence.status === "online", "bob sees alice online");

  const ack = await alice.client.send(conv, "hello from node");
  check(ack.seq === 3 && !ack.duplicate, "send acked with seq 3");
  const msg = await waitFor(() => bob.events.find((e) => e.seq === 3), "live message");
  check(msg.type === "message" && msg.payload.body === "hello from node", "bob receives the message live");

  const r = await bob.client.markRead(conv, bob.client.cursor(conv));
  check(r.seq === 4 && !r.noop, "read marker acked");
  await waitFor(() => alice.events.find((e) => e.type === "read" && e.payload.user_id === b.data.user.id && e.payload.up_to_seq === 3), "read event");
  ok("alice sees bob's read marker reach the message");
  await waitFor(() => bob.client.cursor(conv) === 4, "bob applies his own receipt");
  const again = await bob.client.markRead(conv, bob.client.cursor(conv));
  check(again.noop === true, "reading up to the newest event (his own receipt) is a no-op");

  alice.client.typing(conv, "start");
  const ty = await waitFor(() => bob.frames.find((f) => f.type === "typing" && f.state === "start"), "typing");
  check(ty.user_id === a.data.user.id && ty.ttl_ms > 0, "bob sees alice typing");

  await alice.client.edit(conv, msg.message_id, "hello (edited)");
  await waitFor(() => bob.events.find((e) => e.type === "edit"), "edit");
  await alice.client.remove(conv, msg.message_id);
  await waitFor(() => bob.events.find((e) => e.type === "delete"), "delete");
  ok("edit and delete propagate live");

  // Bob goes offline; alice sends; bob comes back with the same cursors.
  const cursors = bob.client.cursors;
  const before = bob.client.cursor(conv);
  bob.client.stop();
  for (let i = 0; i < 3; i++) await alice.client.send(conv, "while you were away " + i);
  const bob2 = makeUser(b.data, cursors);
  await waitFor(() => bob2.client.cursor(conv) === before + 3, "offline catch-up");
  const seqs = bob2.events.map((e) => e.seq);
  check(seqs.join(",") === [before + 1, before + 2, before + 3].join(","), "reconnect syncs exactly the missed events, in order");

  // Forced reconnect keeps working and the server does not resend.
  bob2.client.forceReconnect();
  await waitFor(() => bob2.readies === 2, "second ready");
  const ack2 = await alice.client.send(conv, "after reconnect");
  await waitFor(() => bob2.client.cursor(conv) === ack2.seq, "live after reconnect");
  const all = bob2.events.map((e) => e.seq);
  check(all.every((s, i) => s === before + 1 + i) && all.at(-1) === ack2.seq, "after reconnect every event applied once, in order");

  // Wrong token is rejected (the client keeps retrying; we just look for the close).
  const bad = new WebSocket(wsURL, ["chat.v1", "bearer.not-a-token"]);
  const rejected = await new Promise((res) => { bad.onerror = () => res(true); bad.onopen = () => res(false); });
  check(rejected, "handshake with a bad token is refused");

  alice.client.stop();
  bob2.client.stop();
  clearTimeout(deadline);
  console.log("PASS");
  process.exit(0);
} catch (e) {
  console.error("FAIL " + e.message);
  process.exit(1);
}

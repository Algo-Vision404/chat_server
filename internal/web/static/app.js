// app.js: minimal UI on top of chat.js. All user-supplied text is
// rendered with textContent; nothing is inserted as HTML.
import { ChatClient, randomId } from "/static/chat.js";

const $ = (id) => document.getElementById(id);
const el = (tag, props = {}, ...children) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k === "class") n.className = v;
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v);
  }
  for (const c of children) n.append(c instanceof Node ? c : document.createTextNode(String(c)));
  return n;
};

// ---- auth (tokens live in sessionStorage: per tab, cleared on close) ----
const auth = {
  get() { try { return JSON.parse(sessionStorage.getItem("chat.tokens")); } catch (_) { return null; } },
  set(t) { sessionStorage.setItem("chat.tokens", JSON.stringify(t)); },
  clear() { sessionStorage.removeItem("chat.tokens"); },
};

let refreshing = null;
async function refresh() {
  if (!refreshing) {
    refreshing = (async () => {
      const t = auth.get();
      if (!t) throw new Error("not logged in");
      const r = await fetch("/v1/auth/refresh", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ refresh_token: t.refresh_token }) });
      if (!r.ok) { logout(); throw new Error("session expired"); }
      auth.set(await r.json());
    })().finally(() => { refreshing = null; });
  }
  return refreshing;
}

async function token() {
  const t = auth.get();
  if (!t) throw new Error("not logged in");
  if (Date.parse(t.access_expires_at) - Date.now() < 30000) await refresh();
  return auth.get().access_token;
}

async function api(method, path, body, retried) {
  const r = await fetch(path, {
    method,
    headers: { "Content-Type": "application/json", Authorization: "Bearer " + (await token()) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (r.status === 401 && !retried) { await refresh(); return api(method, path, body, true); }
  const data = r.status === 204 ? null : await r.json().catch(() => null);
  if (!r.ok) throw new Error((data && data.error && data.error.message) || `HTTP ${r.status}`);
  return data;
}

// ---- state ----
const state = {
  me: null,
  convs: new Map(), // id -> {info, msgs: Map, order: [], pending: Map, markers: Map(user -> {d, r})}
  selected: null,
  presence: new Map(), // user id -> {status, last_seen}
  names: new Map(),
  typing: new Map(), // conv -> Map(user -> expiry)
};
let client = null;

function conv(id) {
  let c = state.convs.get(id);
  if (!c) {
    c = { info: null, msgs: new Map(), order: [], pending: new Map(), markers: new Map() };
    state.convs.set(id, c);
  }
  return c;
}

const name = (id) => state.names.get(id) || (id ? id.slice(0, 8) : "?");

async function loadConversations() {
  const { conversations } = await api("GET", "/v1/conversations");
  const seen = new Set();
  for (const info of conversations) {
    const c = conv(info.id);
    c.info = info;
    seen.add(info.id);
    for (const m of info.members) {
      state.names.set(m.user_id, m.username);
      bumpMarker(c, m.user_id, m.delivered_seq || 0, m.read_seq || 0);
    }
  }
  for (const id of [...state.convs.keys()]) if (!seen.has(id) && state.convs.get(id).info) state.convs.delete(id);
  renderSidebar();
  renderChat();
  // Membership changed, so the presence audience did too: the server only
  // pushes presence on status changes, so fetch current state for anyone
  // who just became a co-member.
  loadPresence().catch(() => {});
}
let reloadTimer = null;
const reloadSoon = () => { clearTimeout(reloadTimer); reloadTimer = setTimeout(() => loadConversations().catch(showSideError), 200); };

// ---- invitations: joining requires consent ----
async function loadInvitations() {
  const { invitations } = await api("GET", "/v1/invitations");
  const ul = $("invitations");
  ul.replaceChildren();
  for (const inv of invitations) {
    const what = inv.conversation_type === "group" ? `group "${inv.title || "group"}"` : "a direct message";
    ul.append(el("li", { "data-conversation": inv.conversation_id },
      el("div", {}, `${inv.invited_by_username} invited you to ${what}`),
      el("div", { class: "row" },
        el("button", { class: "small", "data-action": "accept", onclick: () => answerInvitation(inv.conversation_id, "accept") }, "Accept"),
        el("button", { class: "small", "data-action": "decline", onclick: () => answerInvitation(inv.conversation_id, "decline") }, "Decline"),
        el("button", { class: "small", "data-action": "block", onclick: () => blockUser(inv.invited_by, inv.invited_by_username) }, "Block"))));
  }
  $("invitations-box").hidden = invitations.length === 0;
}

async function answerInvitation(id, action) {
  try {
    await api("POST", `/v1/invitations/${id}/${action}`);
    await loadInvitations();
    if (action === "accept") { await loadConversations(); select(id); }
  } catch (err) { showSideError(err); }
}

async function blockUser(userId, username) {
  if (!confirm(`Block ${username}? They will not be able to invite you, and neither of you will see the other's presence.`)) return;
  try {
    await api("PUT", `/v1/blocks/${userId}`);
    await loadInvitations();
    await loadPresence();
  } catch (err) { showSideError(err); }
}

async function loadPresence() {
  const { presence } = await api("GET", "/v1/presence");
  for (const p of presence) state.presence.set(p.user_id, p);
  renderChat();
}

// ---- events from the server (already ordered and deduplicated) ----
function onEvent(ev) {
  const c = conv(ev.conversation_id);
  const p = ev.payload || {};
  switch (ev.type) {
    case "message": {
      const m = { id: ev.message_id, seq: ev.seq, sender: p.sender_id, body: p.body || "", deleted: !!p.deleted, edited: false, at: ev.created_at };
      c.msgs.set(m.id, m);
      c.order.push(m.id);
      if (p.sender_id === state.me) c.pending.delete(p.client_msg_id);
      break;
    }
    case "edit": {
      const m = c.msgs.get(ev.message_id);
      if (m) { m.body = p.body || ""; m.edited = true; if (p.deleted) m.deleted = true; }
      break;
    }
    case "delete": {
      const m = c.msgs.get(ev.message_id);
      if (m) { m.deleted = true; m.body = ""; }
      break;
    }
    case "delivered":
    case "read": {
      // Markers: "everything from others up to seq N". Events written
      // before markers existed carry message_seq instead of up_to_seq.
      const up = p.up_to_seq ?? p.message_seq ?? 0;
      bumpMarker(c, p.user_id, up, ev.type === "read" ? up : 0);
      break;
    }
    case "member_join":
    case "member_leave":
    case "member_role": {
      const verb = { member_join: "joined", member_leave: p.reason === "removed" ? "was removed" : "left", member_role: `is now ${p.role}` }[ev.type];
      c.order.push({ system: `${name(p.user_id)} ${verb}`, seq: ev.seq });
      reloadSoon();
      break;
    }
  }
  scheduleRender(ev.conversation_id);
  scheduleReceipts();
}

function onFrame(f) {
  if (f.type === "typing") {
    let m = state.typing.get(f.conversation_id);
    if (!m) { m = new Map(); state.typing.set(f.conversation_id, m); }
    if (f.state === "start") m.set(f.user_id, Date.now() + (f.ttl_ms || 5000));
    else m.delete(f.user_id);
    renderTyping();
  } else if (f.type === "invitation") {
    loadInvitations().catch(showSideError);
  } else if (f.type === "presence") {
    state.presence.set(f.user_id, f);
    renderChat();
  } else if (f.type === "error") {
    showChatError(f.message || f.code);
  }
}

// ---- receipts: one marker per member ("read/delivered up to seq N") ----
function marker(c, uid) {
  let m = c.markers.get(uid);
  if (!m) { m = { d: 0, r: 0 }; c.markers.set(uid, m); }
  return m;
}

// Markers only move forward; read implies delivered.
function bumpMarker(c, uid, delivered, read) {
  const m = marker(c, uid);
  m.r = Math.max(m.r, read);
  m.d = Math.max(m.d, delivered, m.r);
}

// Newest message seq from someone else: the furthest a marker can move.
function latestFromOthers(c) {
  let max = 0;
  for (const x of c.order) {
    if (typeof x !== "string") continue;
    const m = c.msgs.get(x);
    if (m && m.sender !== state.me && m.seq > max) max = m.seq;
  }
  return max;
}

// Debounced: a burst of messages becomes one marker move, not one receipt
// each. The open conversation is marked read; the rest delivered.
let receiptTimer = null;
function scheduleReceipts() { clearTimeout(receiptTimer); receiptTimer = setTimeout(sendReceipts, 300); }
function sendReceipts() {
  if (!client || !client.ready || !state.me) return;
  for (const [id, c] of state.convs) {
    const up = latestFromOthers(c);
    if (!up) continue;
    const mine = marker(c, state.me);
    const visible = id === state.selected && document.visibilityState === "visible";
    if (visible && up > mine.r) {
      bumpMarker(c, state.me, up, up);
      client.markRead(id, up).catch(() => {});
    } else if (up > mine.d) {
      bumpMarker(c, state.me, up, 0);
      client.markDelivered(id, up).catch(() => {});
    }
  }
}

// ---- rendering ----
let renderPending = false;
function scheduleRender() {
  if (renderPending) return;
  renderPending = true;
  requestAnimationFrame(() => { renderPending = false; renderSidebar(); renderChat(); });
}

function dmPartner(c) {
  if (!c.info) return null;
  return c.info.members.find((m) => m.user_id !== state.me) || (c.info.invited || [])[0] || null;
}

function convTitle(c) {
  if (!c.info) return "(loading)";
  if (c.info.type === "group") return c.info.title || "group";
  const other = dmPartner(c);
  return other ? other.username : "DM";
}

function renderSidebar() {
  const ul = $("conversations");
  ul.replaceChildren();
  for (const [id, c] of state.convs) {
    if (!c.info) continue;
    const li = el("li", { class: id === state.selected ? "active" : "", onclick: () => select(id) },
      el("span", {}, (c.info.type === "group" ? "# " : "@ ") + convTitle(c)));
    // Unread = others' messages above my read marker.
    const readUpTo = marker(c, state.me).r;
    const unread = id === state.selected ? 0 : c.order.filter((x) => {
      if (typeof x !== "string") return false;
      const m = c.msgs.get(x);
      return m && m.sender !== state.me && !m.deleted && m.seq > readUpTo;
    }).length;
    if (unread) li.append(el("span", { class: "unread" }, unread));
    ul.append(li);
  }
}

function presenceLabel(uid) {
  const p = state.presence.get(uid);
  const status = p ? p.status : "offline";
  const dot = el("span", { class: "dot " + status });
  let text = `${name(uid)} (${status}`;
  if (status === "offline" && p && p.last_seen) text += `, last seen ${new Date(p.last_seen).toLocaleString()}`;
  return el("span", {}, dot, text + ")");
}

function renderChat() {
  const id = state.selected;
  const c = id && state.convs.get(id);
  $("composer").hidden = !c;
  $("add-member").hidden = !(c && c.info && c.info.type === "group");
  $("dm-actions").hidden = !(c && c.info && c.info.type === "dm");
  if (!c) return;
  $("chat-header").replaceChildren(convTitle(c), el("span", { class: "meta muted" }, `  seq ${client ? client.cursor(id) : 0}`));
  const members = $("members");
  members.replaceChildren();
  if (c.info) {
    for (const m of c.info.members) if (m.user_id !== state.me) members.append(presenceLabel(m.user_id));
    for (const m of c.info.invited || []) members.append(el("span", { class: "muted" }, `${m.username} (invited)`));
  }

  const ol = $("messages");
  const atBottom = ol.scrollHeight - ol.scrollTop - ol.clientHeight < 40;
  ol.replaceChildren();
  for (const item of c.order) {
    if (typeof item !== "string") { ol.append(el("li", { class: "system" }, item.system)); continue; }
    const m = c.msgs.get(item);
    const mine = m.sender === state.me;
    const li = el("li", { class: (mine ? "mine " : "") + (m.deleted ? "deleted" : "") },
      el("span", { class: "who" }, name(m.sender)),
      el("span", { class: "body" }, m.deleted ? "message deleted" : m.body));
    if (m.edited && !m.deleted) li.append(el("span", { class: "meta" }, "(edited)"));
    if (mine && !m.deleted) {
      // A member has read m when their read marker reaches m.seq.
      const others = c.info ? c.info.members.filter((x) => x.user_id !== state.me) : [];
      const read = others.filter((x) => marker(c, x.user_id).r >= m.seq).length;
      const delivered = others.filter((x) => marker(c, x.user_id).d >= m.seq).length;
      const ticks = others.length > 0 && read === others.length ? "✓✓ read" : read > 0 ? `✓✓ read by ${read}` : delivered > 0 ? "✓✓ delivered" : "✓ sent";
      li.append(el("span", { class: "meta ticks" + (read ? " read" : "") }, ticks));
      li.append(el("button", { class: "link", onclick: () => editMessage(id, m) }, "edit"));
      li.append(el("button", { class: "link", onclick: () => client.remove(id, m.id).catch(showChatError) }, "delete"));
    }
    ol.append(li);
  }
  for (const [cmid, body] of c.pending) {
    ol.append(el("li", { class: "mine", "data-pending": cmid }, el("span", { class: "who" }, name(state.me)), el("span", { class: "body" }, body), el("span", { class: "meta" }, "sending…")));
  }
  if (atBottom) ol.scrollTop = ol.scrollHeight;
  renderTyping();
}

function renderTyping() {
  const m = state.typing.get(state.selected);
  const now = Date.now();
  const who = m ? [...m].filter(([, exp]) => exp > now).map(([u]) => name(u)) : [];
  $("typing").textContent = who.length ? `${who.join(", ")} ${who.length > 1 ? "are" : "is"} typing…` : "";
}
setInterval(renderTyping, 500);

function select(id) {
  state.selected = id;
  $("chat-error").textContent = "";
  renderSidebar();
  renderChat();
  scheduleReceipts();
  $("body").focus();
}

function editMessage(convId, m) {
  const body = prompt("Edit message", m.body);
  if (body && body !== m.body) client.edit(convId, m.id, body).catch(showChatError);
}

const showSideError = (e) => { $("side-error").textContent = e.message || String(e); };
const showChatError = (e) => { $("chat-error").textContent = e.message || String(e); };

// ---- wiring ----
let lastTyping = 0;
function wireUI() {
  $("composer").addEventListener("submit", (e) => {
    e.preventDefault();
    const body = $("body").value.trim();
    if (!body || !state.selected) return;
    const id = state.selected;
    const cmid = randomId();
    conv(id).pending.set(cmid, body);
    $("body").value = "";
    client.typing(id, "stop");
    lastTyping = 0;
    renderChat();
    client.send(id, body, cmid).catch((err) => { conv(id).pending.delete(cmid); renderChat(); showChatError(err); });
  });
  $("body").addEventListener("input", () => {
    if (!state.selected) return;
    const now = Date.now();
    if (now - lastTyping > 1500) { lastTyping = now; client.typing(state.selected, "start"); }
  });
  $("new-dm").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const u = await api("GET", "/v1/users/by-username/" + encodeURIComponent($("dm-username").value.trim()));
      const c = await api("POST", "/v1/conversations/dm", { user_id: u.id });
      $("dm-username").value = "";
      await loadConversations();
      select(c.id);
    } catch (err) { showSideError(err); }
  });
  $("new-group").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const names = $("group-members").value.split(",").map((s) => s.trim()).filter(Boolean);
      const ids = [];
      for (const n of names) ids.push((await api("GET", "/v1/users/by-username/" + encodeURIComponent(n))).id);
      const c = await api("POST", "/v1/conversations/groups", { title: $("group-title").value, member_ids: ids });
      $("group-title").value = ""; $("group-members").value = "";
      await loadConversations();
      select(c.id);
    } catch (err) { showSideError(err); }
  });
  $("add-member").addEventListener("submit", async (e) => {
    e.preventDefault();
    try {
      const u = await api("GET", "/v1/users/by-username/" + encodeURIComponent($("add-username").value.trim()));
      await api("POST", `/v1/conversations/${state.selected}/members`, { user_id: u.id });
      $("add-username").value = "";
    } catch (err) { showChatError(err); }
  });
  $("block").addEventListener("click", () => {
    const c = state.convs.get(state.selected);
    const other = c && dmPartner(c);
    if (other) blockUser(other.user_id, other.username);
  });
  $("leave").addEventListener("click", async () => {
    if (!confirm("Leave this group?")) return;
    try { await api("DELETE", `/v1/conversations/${state.selected}/members/${state.me}`); } catch (err) { showChatError(err); }
  });
  $("logout").addEventListener("click", async () => {
    try { await api("POST", "/v1/auth/logout"); } catch (_) { /* ignore */ }
    logout();
  });
  let lastActivity = 0;
  for (const evName of ["mousemove", "keydown", "focus"]) {
    window.addEventListener(evName, () => {
      const now = Date.now();
      if (client && now - lastActivity > 30000) { lastActivity = now; client.activity(); }
    });
  }
  document.addEventListener("visibilitychange", scheduleReceipts);
  // Leaving the page (including into the back/forward cache) must close the
  // socket, or the server keeps the user online while they are gone. A page
  // restored from that cache starts a fresh session and resyncs.
  window.addEventListener("pagehide", () => { stopPresenceRefresh(); if (client) { client.stop(); client = null; } });
  window.addEventListener("pageshow", (e) => { if (e.persisted && auth.get() && !client) startSession(); });
}

// Live presence frames are best-effort (a broker can lose one), so the
// page also re-reads presence from the server every minute while online.
let presenceTimer = null;
function startPresenceRefresh() {
  clearInterval(presenceTimer);
  presenceTimer = setInterval(() => { if (client && client.ready) loadPresence().catch(() => {}); }, 60000);
}
function stopPresenceRefresh() { clearInterval(presenceTimer); presenceTimer = null; }

function logout() {
  auth.clear();
  stopPresenceRefresh();
  if (client) client.stop();
  client = null;
  state.convs.clear();
  state.selected = null;
  $("main").hidden = true;
  $("login").hidden = false;
}

async function startSession() {
  // A new client starts with empty cursors and rebuilds history from
  // seq 0, so the local view must start empty too.
  state.convs.clear();
  state.typing.clear();
  const t = auth.get();
  state.me = t.user.id;
  state.names.set(t.user.id, t.user.username);
  $("me").textContent = t.user.username;
  $("login").hidden = true;
  $("main").hidden = false;
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  client = new ChatClient({
    wsURL: `${proto}//${location.host}/v1/ws`,
    getToken: token,
    onAuthExpired: refresh,
    onEvent,
    onFrame,
    onRemoved: (id) => { state.convs.delete(id); if (state.selected === id) state.selected = null; renderSidebar(); renderChat(); },
    onStatus: (s) => { const n = $("conn-status"); n.textContent = s; n.className = "status " + s; },
    onReady: () => { loadConversations().catch(showSideError); loadInvitations().catch(showSideError); },
  });
  client.start();
  startPresenceRefresh();
}

$("login-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  const action = e.submitter && e.submitter.dataset.action === "signup" ? "signup" : "login";
  $("login-error").textContent = "";
  try {
    const r = await fetch(`/v1/auth/${action}`, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ username: $("username").value.trim(), password: $("password").value }) });
    const data = await r.json();
    if (!r.ok) throw new Error(data.error ? data.error.message : `HTTP ${r.status}`);
    auth.set(data);
    $("password").value = "";
    await startSession();
  } catch (err) { $("login-error").textContent = err.message; }
});

wireUI();
if (auth.get()) startSession();

// chat.js: protocol client for the chat server (no DOM; runs in browsers
// and in Node >= 22). Mirrors the Go client library's recovery rules:
//
//  - Events are applied per conversation strictly in seq order. seq <=
//    cursor is a duplicate (ignored); seq > cursor+1 is a gap (sync).
//  - Any watermark with last_seq > cursor triggers sync; unknown
//    conversations sync from 0. Syncs are coalesced, one in flight per
//    conversation.
//  - not_a_member / gone / own member_leave drop the conversation.
//  - No application frame for 2.5x the heartbeat interval means the
//    connection is stale: close and reconnect with backoff + jitter.
//  - Sends and mutations are retried with the same id until answered.

export const SUBPROTOCOL = "chat.v1";

export function randomId() {
  const c = globalThis.crypto;
  if (c && typeof c.randomUUID === "function") {
    try { return c.randomUUID(); } catch (_) { /* insecure context */ }
  }
  const b = new Uint8Array(16);
  c.getRandomValues(b);
  b[6] = (b[6] & 0x0f) | 0x40;
  b[8] = (b[8] & 0x3f) | 0x80;
  const h = [...b].map((x) => x.toString(16).padStart(2, "0")).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

const RETRYABLE = new Set(["internal", "shutting_down", "rate_limited"]);

export class ServerError extends Error {
  constructor(code, message) {
    super(`${code}: ${message || ""}`);
    this.code = code;
  }
}

export class ChatClient {
  /**
   * @param {object} o
   * @param {string} o.wsURL            ws(s)://host/v1/ws
   * @param {() => Promise<string>} o.getToken  current access token
   * @param {(reason: string) => Promise<void>} [o.onAuthExpired] refresh hook
   * @param {(ev: object) => void} [o.onEvent]  applied event, in order
   * @param {(frame: object) => void} [o.onFrame] typing/presence/other
   * @param {(conv: string, code: string) => void} [o.onRemoved]
   * @param {(status: string) => void} [o.onStatus] connecting/online/offline
   * @param {(info: object) => void} [o.onReady]
   * @param {Map<string, number>} [o.cursors] initial cursors (restored state)
   */
  constructor(o) {
    this.o = o;
    this.cursors = o.cursors || new Map();
    this.convs = new Map(); // conv -> {target, inflight, inflightId, inflightAt, probe}
    this.pending = new Map(); // key -> {frame, resolve, reject, sentAt, notBefore}
    this.ws = null;
    this.ready = false;
    this.stopped = true;
    this.userId = null;
    this.staleMs = 37500;
    this.backoff = 250;
    this.lastFrame = 0;
    this.snap = null;
    this.stats = { connects: 0, readies: 0, stale: 0, syncs: 0, applied: 0, gaps: 0, dups: 0 };
  }

  start() {
    if (!this.stopped) return;
    this.stopped = false;
    this.tick = setInterval(() => this._tick(), 250);
    this._connect();
  }

  stop() {
    this.stopped = true;
    clearInterval(this.tick);
    clearTimeout(this.reconnectTimer);
    if (this.ws) this.ws.close(1000, "client stop");
    this.ws = null;
    this.ready = false;
    for (const p of this.pending.values()) p.reject(new Error("client stopped"));
    this.pending.clear();
  }

  forceReconnect() {
    if (this.ws) this.ws.close(4100, "client reconnect");
  }

  cursor(conv) { return this.cursors.get(conv) || 0; }

  _status(s) { if (this.o.onStatus) this.o.onStatus(s); }

  async _connect() {
    if (this.stopped) return;
    this._status("connecting");
    let token;
    try {
      token = await this.o.getToken();
    } catch (e) {
      this._scheduleReconnect();
      return;
    }
    if (this.stopped) return;
    let ws;
    try {
      ws = new WebSocket(this.o.wsURL, [SUBPROTOCOL, "bearer." + token]);
    } catch (e) {
      this._scheduleReconnect();
      return;
    }
    this.ws = ws;
    this.ready = false;
    this.snap = null;
    this.lastFrame = Date.now();
    for (const p of this.pending.values()) p.sentAt = 0;
    ws.onopen = () => { this.stats.connects++; this.lastFrame = Date.now(); };
    ws.onmessage = (m) => {
      if (ws !== this.ws) return;
      this.lastFrame = Date.now();
      let f;
      try { f = JSON.parse(m.data); } catch (_) { return; }
      this._handle(f);
      this._pump();
    };
    ws.onclose = async (e) => {
      if (ws !== this.ws) return;
      this.ws = null;
      this.ready = false;
      for (const st of this.convs.values()) st.inflight = false;
      this._status("offline");
      if (this.stopped) return;
      if (e.code === 4001 && this.o.onAuthExpired) {
        try { await this.o.onAuthExpired("session expired"); } catch (_) { /* fall through */ }
      }
      this._scheduleReconnect(e.code === 4100 ? 0 : undefined);
    };
  }

  _scheduleReconnect(delay) {
    if (this.stopped) return;
    if (delay === undefined) {
      // Equal jitter: half fixed, half random.
      delay = this.backoff / 2 + Math.random() * (this.backoff / 2);
      this.backoff = Math.min(this.backoff * 2, 30000);
    }
    clearTimeout(this.reconnectTimer);
    this.reconnectTimer = setTimeout(() => this._connect(), delay);
  }

  _tick() {
    const now = Date.now();
    if (this.ws && this.ws.readyState === 1 && now - this.lastFrame > this.staleMs) {
      this.stats.stale++;
      const ws = this.ws;
      this.ws = null;
      this.ready = false;
      for (const st of this.convs.values()) st.inflight = false;
      this._status("offline");
      try { ws.close(4003, "stale"); } catch (_) { /* ignore */ }
      this._scheduleReconnect();
      return;
    }
    for (const [conv, st] of this.convs) {
      if (st.inflight && now - st.inflightAt > 10000) { st.inflight = false; this._want(conv, st.target); }
    }
    this._pump();
    this._resend(now);
  }

  _write(obj) {
    if (this.ws && this.ws.readyState === 1) this.ws.send(JSON.stringify(obj));
  }

  _state(conv) {
    let st = this.convs.get(conv);
    if (!st) { st = { target: 0, inflight: false, probe: false }; this.convs.set(conv, st); }
    return st;
  }

  _want(conv, seq) {
    const st = this._state(conv);
    if (seq > st.target) st.target = seq;
  }

  _pump() {
    if (!this.ready) return;
    let budget = 20; // per pump; the server also rate-limits sync
    for (const [conv, st] of this.convs) {
      if (budget <= 0) break;
      if (st.inflight) continue;
      if (st.target <= this.cursor(conv) && !st.probe) continue;
      st.inflight = true;
      st.inflightAt = Date.now();
      st.inflightId = randomId();
      this.stats.syncs++;
      budget--;
      this._write({ type: "sync", request_id: st.inflightId, conversation_id: conv, after_seq: this.cursor(conv), limit: 200 });
    }
  }

  _handle(f) {
    switch (f.type) {
      case "ready":
      case "watermarks":
        this._onWatermarks(f);
        break;
      case "event":
        this._apply(f.event);
        break;
      case "sync_result": {
        const st = this.convs.get(f.conversation_id);
        if (!st || !st.inflight || st.inflightId !== f.request_id) return;
        st.inflight = false;
        st.probe = false;
        for (const ev of f.events) this._apply(ev);
        const cur = this.convs.get(f.conversation_id);
        if (cur && f.last_seq > cur.target) cur.target = f.last_seq;
        break;
      }
      case "ack":
        this._resolve(this._key(f.conversation_id, f.client_msg_id, f.request_id), f);
        break;
      case "error":
        this._onError(f);
        break;
      default:
        if (this.o.onFrame) this.o.onFrame(f);
    }
  }

  _onWatermarks(f) {
    if (f.type === "ready" && f.page === 0) {
      if (f.user_id) this.userId = f.user_id;
      if (f.heartbeat_interval_ms) this.staleMs = f.heartbeat_interval_ms * 2.5;
    }
    for (const w of f.watermarks) this._want(w.conversation_id, w.last_seq);
    if (f.full) {
      if (f.page === 0) this.snap = { id: f.snapshot_id, next: 0, seen: new Set() };
      const s = this.snap;
      if (s && s.id === f.snapshot_id && s.next === f.page) {
        s.next++;
        for (const w of f.watermarks) s.seen.add(w.conversation_id);
        if (!f.has_more) {
          for (const conv of this.cursors.keys()) {
            if (!s.seen.has(conv)) this._state(conv).probe = true;
          }
          this.snap = null;
        }
      } else {
        this.snap = null;
      }
    }
    if (f.type === "ready" && !f.has_more) {
      this.ready = true;
      this.backoff = 250;
      this.stats.readies++;
      this._status("online");
      this._resend(Date.now());
      if (this.o.onReady) this.o.onReady({ userId: this.userId });
    }
  }

  _apply(ev) {
    const cur = this.cursor(ev.conversation_id);
    if (ev.seq <= cur) { this.stats.dups++; return; }
    if (ev.seq !== cur + 1) { this.stats.gaps++; this._want(ev.conversation_id, ev.seq); return; }
    this.cursors.set(ev.conversation_id, ev.seq);
    this.stats.applied++;
    if (this.o.onEvent) this.o.onEvent(ev);
    if (ev.type === "member_leave" && ev.payload && ev.payload.user_id === this.userId) {
      this._drop(ev.conversation_id, "not_a_member");
    }
  }

  _drop(conv, code) {
    this.cursors.delete(conv);
    this.convs.delete(conv);
    if (this.o.onRemoved) this.o.onRemoved(conv, code);
  }

  _onError(e) {
    if (e.conversation_id && e.request_id) {
      const st = this.convs.get(e.conversation_id);
      if (st && st.inflightId === e.request_id) {
        st.inflight = false;
        if (e.code === "not_a_member" || e.code === "gone") this._drop(e.conversation_id, e.code);
        else st.inflightAt = Date.now();
        return;
      }
    }
    if (e.client_msg_id || e.request_id) {
      const key = this._key(e.conversation_id, e.client_msg_id, e.request_id);
      const p = this.pending.get(key);
      if (p) {
        if (RETRYABLE.has(e.code)) {
          p.sentAt = 0;
          p.notBefore = Date.now() + Math.max(200, e.retry_after_ms || 0);
        } else {
          this.pending.delete(key);
          p.reject(new ServerError(e.code, e.message));
        }
        return;
      }
    }
    if (this.o.onFrame) this.o.onFrame(e);
  }

  _key(conv, clientMsgId, requestId) {
    return clientMsgId ? `m:${conv}/${clientMsgId}` : `r:${requestId}`;
  }

  _resolve(key, ack) {
    const p = this.pending.get(key);
    if (!p) return;
    this.pending.delete(key);
    p.resolve(ack);
  }

  _resend(now) {
    if (!this.ready) return;
    for (const p of this.pending.values()) {
      if (now < p.notBefore) continue;
      if (!p.sentAt || now - p.sentAt > 5000) {
        p.sentAt = now;
        this._write(p.frame);
      }
    }
  }

  _request(key, frame) {
    return new Promise((resolve, reject) => {
      const p = { frame, resolve, reject, sentAt: 0, notBefore: 0 };
      this.pending.set(key, p);
      if (this.ready) { p.sentAt = Date.now(); this._write(frame); }
    });
  }

  /** Send a message; resolves with the ACK (retried until answered). */
  send(conv, body, clientMsgId = randomId()) {
    return this._request(this._key(conv, clientMsgId), { type: "send", conversation_id: conv, client_msg_id: clientMsgId, body });
  }

  _mutate(frame) {
    frame.request_id = randomId();
    return this._request(this._key(frame.conversation_id, "", frame.request_id), frame);
  }

  edit(conv, msg, body) { return this._mutate({ type: "edit", conversation_id: conv, message_id: msg, body }); }
  remove(conv, msg) { return this._mutate({ type: "delete", conversation_id: conv, message_id: msg }); }
  /** Move my read marker: every message from others up to seq has been read. */
  markRead(conv, upToSeq) { return this._mutate({ type: "receipt", conversation_id: conv, kind: "read", up_to_seq: upToSeq }); }
  /** Move my delivered marker. */
  markDelivered(conv, upToSeq) { return this._mutate({ type: "receipt", conversation_id: conv, kind: "delivered", up_to_seq: upToSeq }); }

  /** Ephemeral frames: sent once if connected, never retried. */
  typing(conv, state) { if (this.ready) this._write({ type: "typing", conversation_id: conv, state }); }
  activity() { if (this.ready) this._write({ type: "activity" }); }
}

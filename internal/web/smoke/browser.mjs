// Two-tab browser test of the real page (index.html + app.js + chat.js),
// driven through the Chrome DevTools Protocol with no dependencies:
//   node browser.mjs <base-url> <chrome-or-edge-path>
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const [base, browserPath] = process.argv.slice(2);
if (!base || !browserPath) { console.error("usage: node browser.mjs <base-url> <browser>"); process.exit(2); }
const suffix = Math.random().toString(36).slice(2, 7);
const profile = mkdtempSync(join(tmpdir(), "chat-browser-"));
const browser = spawn(browserPath, [
  "--headless=new", "--remote-debugging-port=0", `--user-data-dir=${profile}`,
  "--no-first-run", "--no-default-browser-check", "--disable-gpu", "--disable-extensions",
  "--disable-background-timer-throttling", "--disable-renderer-backgrounding", "--disable-backgrounding-occluded-windows",
  // CI runners (e.g. Ubuntu 24.04 with AppArmor) often cannot start Chrome's
  // sandbox; the page under test is our own, so this is acceptable there.
  ...(process.env.CI ? ["--no-sandbox"] : []),
  "about:blank",
], { stdio: ["ignore", "ignore", "pipe"] });
let browserStderr = "";
let browserExit = null;
browser.stderr.on("data", (d) => { browserStderr = (browserStderr + d).slice(-4000); });
browser.on("exit", (code, signal) => { browserExit = { code, signal }; });

let failed = false;
function cleanup() {
  try { browser.kill(); } catch (_) { /* ignore */ }
  setTimeout(() => { try { rmSync(profile, { recursive: true, force: true }); } catch (_) { /* locked */ } }, 500);
}
const deadline = setTimeout(() => { console.error("FAIL: timed out"); failed = true; cleanup(); process.exit(1); }, 150000);
const ok = (m) => console.log("ok   " + m);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Chrome can take well over 10s to start on a loaded CI runner.
async function devtoolsPort() {
  const f = join(profile, "DevToolsActivePort");
  const t0 = Date.now();
  while (Date.now() - t0 < 45000) {
    if (existsSync(f)) {
      const port = readFileSync(f, "utf8").split("\n")[0].trim();
      if (port) return port;
    }
    if (browserExit) {
      throw new Error(`browser exited during startup (code ${browserExit.code}, signal ${browserExit.signal}):\n${browserStderr}`);
    }
    await sleep(50);
  }
  throw new Error(`browser did not start within 45s (no DevToolsActivePort):\n${browserStderr}`);
}

class Tab {
  constructor(name, wsUrl) {
    this.name = name;
    this.nextId = 1;
    this.waiting = new Map();
    this.ws = new WebSocket(wsUrl);
    this.ws.onmessage = (m) => {
      const msg = JSON.parse(m.data);
      if (msg.id && this.waiting.has(msg.id)) {
        const { resolve, reject } = this.waiting.get(msg.id);
        this.waiting.delete(msg.id);
        if (msg.error) reject(new Error(msg.error.message)); else resolve(msg.result);
      }
    };
    this.opened = new Promise((r) => { this.ws.onopen = r; });
  }
  call(method, params = {}) {
    const id = this.nextId++;
    this.ws.send(JSON.stringify({ id, method, params }));
    return new Promise((resolve, reject) => this.waiting.set(id, { resolve, reject }));
  }
  async eval(expr) {
    const r = await this.call("Runtime.evaluate", { expression: expr, awaitPromise: true, returnByValue: true });
    if (r.exceptionDetails) throw new Error(`${this.name}: ${r.exceptionDetails.exception?.description || r.exceptionDetails.text}`);
    return r.result.value;
  }
  async waitFor(expr, what, ms = 10000) {
    const t0 = Date.now();
    for (;;) {
      let v;
      try { v = await this.eval(expr); } catch (_) { v = false; }
      if (v) return v;
      if (Date.now() - t0 > ms) throw new Error(`${this.name}: timed out waiting for ${what}`);
      await sleep(50);
    }
  }
  async goto(url) {
    await this.call("Page.navigate", { url });
    await this.waitFor(`document.readyState === "complete" && location.href.startsWith(${JSON.stringify(url)})`, "page load");
  }
}

async function openTab(port, name) {
  const r = await fetch(`http://127.0.0.1:${port}/json/new?about:blank`, { method: "PUT" });
  const t = new Tab(name, (await r.json()).webSocketDebuggerUrl);
  await t.opened;
  await t.call("Page.enable");
  await t.call("Runtime.enable");
  await t.call("Emulation.setFocusEmulationEnabled", { enabled: true });
  return t;
}

// DOM helpers evaluated inside the page.
const setValue = (sel, v) => `(() => { const n = document.querySelector(${JSON.stringify(sel)}); n.value = ${JSON.stringify(v)}; n.dispatchEvent(new Event("input", { bubbles: true })); return true; })()`;
const submit = (form, button) => `(() => { const f = document.querySelector(${JSON.stringify(form)}); f.requestSubmit(${button ? `f.querySelector(${JSON.stringify(button)})` : ""}); return true; })()`;
const text = (sel) => `(document.querySelector(${JSON.stringify(sel)})?.textContent || "")`;
const messagesText = `[...document.querySelectorAll("#messages li")].map((li) => li.textContent).join("\\n")`;
const clickConv = (label) => `(() => { const li = [...document.querySelectorAll("#conversations li")].find((x) => x.textContent.includes(${JSON.stringify(label)})); if (!li) return false; li.click(); return true; })()`;

async function signup(tab, username) {
  await tab.goto(base + "/");
  await tab.eval(setValue("#username", username));
  await tab.eval(setValue("#password", "password123"));
  await tab.eval(submit("#login-form", 'button[data-action="signup"]'));
  await tab.waitFor(`!document.getElementById("main").hidden && ${text("#conn-status")} === "online"`, "logged in and online");
}

try {
  const port = await devtoolsPort();
  const A = await openTab(port, "alice-tab");
  const B = await openTab(port, "bob-tab");
  globalThis.__tabs = [A, B];
  const alice = "alice_" + suffix, bob = "bob_" + suffix;

  await signup(A, alice);
  await signup(B, bob);
  ok("two tabs signed up and connected (status: online)");

  await A.eval(setValue("#dm-username", bob));
  await A.eval(submit("#new-dm"));
  await A.waitFor(`${text("#chat-header")}.includes(${JSON.stringify(bob)})`, "DM open in alice's tab");
  await A.waitFor(`${text("#members")}.includes("(invited)") && !${text("#members")}.includes("online")`, "bob shown as invited, no presence");
  ok("alice creates a DM; bob is only invited and his presence is not visible");
  await B.waitFor(`${text("#invitations")}.includes(${JSON.stringify(alice + " invited you")})`, "invitation in bob's tab");
  await B.eval(`document.querySelector('#invitations button[data-action="accept"]').click(); true`);
  await B.waitFor(`${text("#chat-header")}.includes(${JSON.stringify(alice)})`, "DM open in bob's tab");
  await B.waitFor(`document.getElementById("invitations-box").hidden`, "invitation cleared");
  ok("bob sees the invitation live and accepts it");

  await A.waitFor(`${text("#members")}.includes("online")`, "bob online in alice's header");
  ok("alice sees bob's presence: online");

  await A.eval(setValue("#body", "h"));
  await B.waitFor(`${text("#typing")}.includes("is typing")`, "typing indicator");
  ok("bob sees 'alice is typing…'");

  await A.eval(setValue("#body", "hi bob, from a real browser"));
  await A.eval(submit("#composer"));
  await B.waitFor(`${messagesText}.includes("hi bob, from a real browser")`, "message in bob's tab");
  ok("message delivered live to the other tab");
  await A.waitFor(`${messagesText}.includes("✓✓")`, "receipt tick");
  ok("alice sees the receipt (" + (await A.eval(`[...document.querySelectorAll(".ticks")].at(-1).textContent`)) + ")");

  await A.eval(`window.prompt = () => "hi bob (fixed typo)"; true`);
  await A.eval(`[...document.querySelectorAll("#messages li.mine button")].find((b) => b.textContent === "edit").click(); true`);
  await B.waitFor(`${messagesText}.includes("hi bob (fixed typo)(edited)")`, "edit in bob's tab");
  ok("edit propagates");

  // Bob's tab goes away (navigates off the page); alice keeps talking.
  await B.goto("about:blank");
  await A.waitFor(`${text("#members")}.includes("last seen")`, "bob offline with last_seen", 15000);
  ok("alice sees bob go offline with a last-seen time");
  for (const m of ["while you were away 1", "while you were away 2"]) {
    await A.eval(setValue("#body", m));
    await A.eval(submit("#composer"));
  }
  await A.waitFor(`!${messagesText}.includes("sending…") && ${messagesText}.includes("while you were away 2")`, "acks for offline sends");
  await A.eval(`[...document.querySelectorAll("#messages li.mine")].find((li) => li.textContent.includes("away 1")).querySelector("button:nth-of-type(2)").click(); true`);
  await A.waitFor(`${messagesText}.includes("message deleted")`, "delete in alice's tab");

  // Bob comes back: same tab session (sessionStorage), history resyncs.
  await B.goto(base + "/");
  await B.waitFor(`${text("#conn-status")} === "online"`, "bob reconnected");
  await B.waitFor(clickConv(alice), "DM listed after return");
  const got = await B.waitFor(`(() => { const t = ${messagesText}; return t.includes("while you were away 2") && t.includes("message deleted") ? t : false; })()`, "resync");
  if (got.includes("while you were away 1")) throw new Error("deleted message content visible after resync");
  ok("bob returns; history resyncs, including the message sent and deleted while he was away");
  await A.waitFor(`${text("#members")}.includes("online")`, "bob online again");
  ok("alice sees bob back online");

  clearTimeout(deadline);
  console.log("PASS");
} catch (e) {
  failed = true;
  console.error("FAIL " + e.message);
  try {
    const m = await (await fetch(base + "/metrics")).text();
    console.error("  server: " + m.split("\n").filter((l) => l.startsWith("chat_ws_connections")).join("; "));
  } catch (_) { /* ignore */ }
  for (const t of globalThis.__tabs || []) {
    try {
      console.error(`  [${t.name}] url=${await t.eval("location.href")} status=${await t.eval(text("#conn-status"))} members=${await t.eval(text("#members"))}`);
    } catch (_) { /* tab gone */ }
  }
} finally {
  cleanup();
  setTimeout(() => process.exit(failed ? 1 : 0), 700);
}

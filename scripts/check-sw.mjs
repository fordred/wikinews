#!/usr/bin/env node
// Browser e2e: load the site in headless Chrome/Chromium (fresh profile),
// assert the service worker REGISTERS and reaches `activated`, the page is
// controlled, the precache is populated, and no CSP/Trusted-Types/SW console
// errors were logged. Unit tests cannot catch SW lifecycle failures (TT
// sink blocking register(), response CSP blocking SW-context fetch()).
//
// Usage: node scripts/check-sw.mjs [--url https://.../] [--timeout-ms 25000]
// Chrome discovery: $CHROME_PATH, then macOS app paths, then PATH names.

import { execSync, spawn } from "node:child_process";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

const args = process.argv.slice(2);
const argOf = (name, fallback) => {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
};
const url = argOf("--url", "https://wikinews.ford-red.workers.dev/");
const timeoutMs = Number(argOf("--timeout-ms", "25000"));

function chromePath() {
  if (process.env.CHROME_PATH && existsSync(process.env.CHROME_PATH)) return process.env.CHROME_PATH;
  const mac = [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Helium.app/Contents/MacOS/Helium",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
  ];
  for (const p of mac) if (existsSync(p)) return p;
  for (const name of ["google-chrome", "chromium", "chrome", "headless_shell"]) {
    try {
      const p = execSync(`command -v ${name}`, { encoding: "utf8" }).trim();
      if (p) return p;
    } catch { /* keep looking */ }
  }
  throw new Error("No Chrome/Chromium found (set CHROME_PATH)");
}

const freePort = () =>
  new Promise((resolve, reject) => {
    const s = createServer();
    s.once("error", reject);
    s.listen(0, "127.0.0.1", () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
  });

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const bin = chromePath();
const port = await freePort();
const profile = mkdtempSync(join(tmpdir(), "wikinews-sw-check-"));
const chrome = spawn(bin, [
  "--headless=new",
  `--remote-debugging-port=${port}`,
  `--user-data-dir=${profile}`,
  "--no-first-run",
  "--disable-gpu",
  "--mute-audio",
  "about:blank",
], { stdio: ["ignore", "ignore", "pipe"] });
let chromeStderr = "";
chrome.stderr?.on("data", (d) => { chromeStderr += d.toString(); });

const cleanup = async () => {
  if (chrome.exitCode === null) {
    const exited = new Promise((resolve) => chrome.once("exit", () => resolve(true)));
    chrome.kill("SIGTERM");
    const done = await Promise.race([exited, sleep(2000).then(() => false)]);
    if (!done) {
      chrome.kill("SIGKILL");
      await Promise.race([exited, sleep(2000)]);
    }
  }
  try { rmSync(profile, { recursive: true, force: true }); } catch { /* best effort */ }
};

async function pageWsUrl() {
  const deadline = Date.now() + 15000;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`http://127.0.0.1:${port}/json/list`);
      const targets = await res.json();
      const page = targets.find((t) => t.type === "page" && t.webSocketDebuggerUrl);
      if (page) return page.webSocketDebuggerUrl;
    } catch { /* chrome not up yet */ }
    if (chrome.exitCode !== null) throw new Error(`chrome exited early (${chrome.exitCode}): ${chromeStderr.slice(0, 400)}`);
    await sleep(300);
  }
  throw new Error(`no debuggable page target: ${chromeStderr.slice(0, 400)}`);
}

let failed = false;
try {
  const ws = new WebSocket(await pageWsUrl());
  await Promise.race([
    new Promise((resolve, reject) => {
      ws.onopen = resolve;
      ws.onerror = reject;
    }),
    sleep(15000).then(() => { throw new Error("WebSocket open timed out"); }),
  ]);
  let nextId = 1;
  const pending = new Map();
  const consoleErrors = [];
  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && pending.has(msg.id)) {
      const { resolve, reject } = pending.get(msg.id);
      pending.delete(msg.id);
      if (msg.error) reject(new Error(JSON.stringify(msg.error)));
      else resolve(msg.result);
      return;
    }
    if (msg.method === "Runtime.consoleAPICalled" && msg.params.type === "error") {
      consoleErrors.push(msg.params.args?.map((a) => a.value ?? a.description ?? "").join(" "));
    }
    if (msg.method === "Runtime.exceptionThrown") {
      consoleErrors.push(msg.params.exceptionDetails?.text ?? "exception");
    }
    if (msg.method === "Log.entryAdded" && msg.params.entry.level === "error") {
      consoleErrors.push(msg.params.entry.text);
    }
  };
  ws.onclose = () => {
    for (const p of pending.values()) p.reject(new Error("WebSocket closed"));
    pending.clear();
  };
  const send = (method, params = {}) =>
    new Promise((resolve, reject) => {
      const id = nextId++;
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`CDP ${method} timed out`));
      }, 15000);
      pending.set(id, {
        resolve: (v) => { clearTimeout(timer); resolve(v); },
        reject: (e) => { clearTimeout(timer); reject(e); },
      });
      ws.send(JSON.stringify({ id, method, params }));
    });
  const evaluate = async (expression) => {
    const r = await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true });
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.text ?? JSON.stringify(r.exceptionDetails));
    return r.result?.value;
  };

  await send("Runtime.enable");
  await send("Page.enable");
  await send("Log.enable");
  await send("Page.navigate", { url });
  await sleep(1000); // let the inline registration script run

  const probe = `navigator.serviceWorker.getRegistrations().then(async (regs) => {
    if (!regs.length) return { state: "none" };
    const r = regs[0];
    const state = r.active ? "activated" : r.installing ? "installing" : r.waiting ? "waiting" : "redundant";
    let cacheKeys = [];
    try {
      for (const name of await caches.keys()) {
        const c = await caches.open(name);
        cacheKeys = (await c.keys()).slice(0, 16).map((req) => new URL(req.url).pathname);
        break;
      }
    } catch {}
    return { state, scope: r.scope, controlled: !!navigator.serviceWorker.controller, cacheKeys };
  })`;

  const deadline = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < deadline) {
    last = await evaluate(probe).catch((e) => ({ state: `probe-error: ${e}` }));
    if (last?.state === "activated") break;
    if (last?.state === "redundant") break;
    await sleep(500);
  }

  const relevant = consoleErrors.filter((e) => /Content Security|Trusted|serviceWorker|Failed to register/i.test(e));
  const report = { url, sw: last, consoleErrors: relevant };
  console.log(JSON.stringify(report, null, 2));
  if (last?.state !== "activated") failed = true;
  if (!last?.controlled && last?.state === "activated") {
    // clients.claim() in activate should control this page; reload proves persistence
    await send("Page.reload", {});
    await sleep(2500);
    const after = await evaluate(probe).catch(() => null);
    report.swAfterReload = after;
    if (!after?.controlled) failed = true;
  }
  if (!last?.cacheKeys?.length) failed = true;
  // Recheck after any reload: errors emitted during the forced reload
  // phase are appended to consoleErrors after the first filter ran.
  const relevantAfterReload = consoleErrors.filter((e) => /Content Security|Trusted|serviceWorker|Failed to register/i.test(e));
  report.consoleErrors = relevantAfterReload;
  if (relevantAfterReload.length) failed = true;
  ws.close();
} catch (e) {
  console.error(`check-sw failed: ${e?.stack ?? e}`);
  failed = true;
} finally {
  await cleanup();
}
process.exit(failed ? 1 : 0);

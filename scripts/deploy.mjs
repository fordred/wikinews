#!/usr/bin/env node
// Deploy the wikinews Worker via the Cloudflare API with git annotations
// (workers/commit_sha + workers/message on the new version).
//
// Why not `wrangler deploy`? Verified 2026-12-25: wrangler does not set
// commit annotations for local deploys (even with GITHUB_* env vars set);
// the version ends up with only {workers/triggered_by: version_upload}.
// This script sets annotations explicitly at upload time. Schedules and
// the workers.dev subdomain route are separate resources and persist
// across uploads (set them once via API/Wrangler; see PLAN.md); the
// post-upload verification below asserts the cron schedule survived.
//
// Upload metadata (bindings, cache options, compatibility date) is
// DERIVED from worker/wrangler.jsonc — never hand-mirror it here, or a
// binding added in wrangler.jsonc silently vanishes from production
// deploys. Binding types this generator does not map are rejected
// loudly instead of being dropped (see UNSUPPORTED_BINDING_KEYS).
//
// Auth (first match):
//   1. CLOUDFLARE_API_TOKEN env var
//   2. macOS Keychain item `wikinews-deploy-token` (scoped API token:
//      Workers Scripts Read+Write on this account; rotate/revoke in the
//      dashboard under My Profile > API Tokens, name `wikinews-deploy`)
// Wrangler's interactive OAuth login is NOT used: it expires on its own
// schedule and broke deploys mid-session on 2026-12-26.
// Account: CLOUDFLARE_ACCOUNT_ID env var, else the sole account on the token.
// ADMIN_TOKEN is required (the secret_text binding for the __admin
// endpoints; uploads without it would drop the existing secret): from
// ADMIN_TOKEN env, else Keychain item `wikinews-admin-token`.
// Usage: ADMIN_TOKEN=... CLOUDFLARE_API_TOKEN=... node scripts/deploy.mjs [--dry-run]
// Flags: --allow-dirty (deploy uncommitted tree, annotated "-dirty"),
// --force-purge (purge edge cache even if render version unchanged),
// --allow-stale (exit 0 even if post-deploy purge/verification fails; version is live),
// --rollback <versionId> (redeploy a previous Worker version, then purge).
// Post-upload edge purge runs unless the live /sw.js render version already
// matches the new bundle (output unchanged); purge failure exits nonzero
// unless --allow-stale. Previous version id is printed before upload.
// After purge, the live deployment is verified (render version on
// /sw.js, GET / and /__admin/status reachable, cron schedules intact);
// verification failure also exits nonzero unless --allow-stale.

import { execFileSync } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const workerDir = join(root, "worker");
const SITE = "https://wikinews.ford-red.workers.dev";
const argv = process.argv.slice(2);
const dryRun = argv.includes("--dry-run");
const allowDirty = argv.includes("--allow-dirty");
const forcePurge = argv.includes("--force-purge");
const allowStale = argv.includes("--allow-stale");
const rollbackIdx = argv.indexOf("--rollback");
const rollbackId = rollbackIdx >= 0 ? argv[rollbackIdx + 1] : null;
if (rollbackIdx >= 0 && !rollbackId) throw new Error("--rollback requires a version id");

const git = (...args) => execFileSync("git", args, { cwd: root, encoding: "utf8" }).trim();
const gitSha = git("rev-parse", "HEAD");
const gitSubject = git("log", "-1", "--pretty=%s");
const dirty = git("status", "--porcelain").length > 0;
if (dirty && !allowDirty && !dryRun) {
  throw new Error("working tree is dirty: commit/stash first, or pass --allow-dirty (deploy would be annotated with the wrong commit otherwise)");
}

const config = JSON.parse(readFileSync(join(workerDir, "wrangler.jsonc"), "utf8"));
const kvId = config.kv_namespaces?.find((n) => n.binding === "KV")?.id;
if (!kvId) throw new Error("KV binding not found in worker/wrangler.jsonc");
const expectedCrons = config.triggers?.crons ?? [];
// Binding-bearing wrangler.jsonc keys the generator below does not map
// to upload metadata yet. Fail loudly rather than silently dropping
// them from production deploys: extend the generator when adding one.
const UNSUPPORTED_BINDING_KEYS = [
  "d1_databases", "r2_buckets", "queues", "durable_objects", "workflows",
  "vectorize", "hyperdrive", "ai", "browser", "images", "assets",
  "analytics_engine_datasets", "mtls_certificates",
];
for (const key of UNSUPPORTED_BINDING_KEYS) {
  if (config[key] !== undefined) {
    throw new Error(`wrangler.jsonc sets unsupported-for-deploy.mjs binding key "${key}": extend the metadata generator in scripts/deploy.mjs instead of dropping it silently`);
  }
}
const cacheOptions = config.cache
  ? { enabled: config.cache.enabled ?? true, cross_version_cache: config.cache.cross_version_cache ?? false }
  : { enabled: true, cross_version_cache: true };
const observabilitySettings = config.observability ?? {
  enabled: true,
  redact_query_string: true,
  issues: { enabled: true },
  logs: { enabled: true, head_sampling_rate: 1 },
  traces: { enabled: true, head_sampling_rate: 0.1 },
};

// Bundle with the locally pinned esbuild (worker/package.json devDep) —
// never `npx -y` (fetches latest arbitrary code with deploy secrets in env).
let code = "";
let sourceMap = null;
let renderVersion = null;
if (!rollbackId) {
  const esbuildBin = join(workerDir, "node_modules", ".bin", "esbuild");
  if (!existsSync(esbuildBin)) {
    throw new Error(`esbuild not found at ${esbuildBin}: run 'npm ci' in worker/ first`);
  }
  const tmpDir = mkdtempSync(join(tmpdir(), "wikinews-deploy-"));
  try {
    execFileSync(
      esbuildBin,
      // Linked source map: worker.mjs ends with a sourceMappingURL comment
      // and worker.mjs.map sits beside it. The map is uploaded as a second
      // multipart part below (the same shape Wrangler sends from 4.150),
      // so Workers Issues/log stack traces resolve to TS lines. Without
      // this the custom API upload silently deployed unmapped bundles.
      ["src/index.ts", "--bundle", "--format=esm", "--target=es2022", "--sourcemap", `--outfile=${join(tmpDir, "worker.mjs")}`],
      { cwd: workerDir, stdio: "inherit" },
    );
    const bundlePath = join(tmpDir, "worker.mjs");
    code = readFileSync(bundlePath, "utf8");
    const rawMap = JSON.parse(readFileSync(join(tmpDir, "worker.mjs.map"), "utf8"));
    // Normalize like Wrangler: map.file is the deployed module name, and
    // sources are rewritten relative to worker/ (esbuild emits paths
    // relative to the temp outfile dir, which would leak this machine's
    // temp path into every stack trace).
    rawMap.file = "worker.mjs";
    rawMap.sources = rawMap.sources.map((s) => {
      const rel = relative(workerDir, resolve(tmpDir, s));
      return rel.startsWith("..") ? s : rel.split("\\").join("/");
    });
    sourceMap = JSON.stringify(rawMap);
    // The hex version is computed at runtime (FNV over sources), so it does
    // not exist as a literal in the bundle. Import a throwaway copy with an
    // appended export of SW_CACHE (the deployed `code` is untouched — and
    // must stay export-free: workerd rejects non-handler entry exports).
    // Any failure falls back to null, which forces the purge (safe).
    try {
      const { pathToFileURL } = await import("node:url");
      const extractPath = join(tmpDir, "bundle-extract.mjs");
      writeFileSync(extractPath, `${code}\nexport const __wikinewsRenderVersion = SW_CACHE.slice("wikinews-v".length);\n`);
      const mod = await import(pathToFileURL(extractPath).href);
      renderVersion = typeof mod.__wikinewsRenderVersion === "string" && /^[0-9a-f]+$/.test(mod.__wikinewsRenderVersion)
        ? mod.__wikinewsRenderVersion
        : null;
    } catch {
      renderVersion = null;
    }
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

const annotations = {
  "workers/commit_sha": gitSha,
  "workers/message": `git ${gitSha.slice(0, 9)} ${gitSubject}${dirty ? " (dirty)" : ""}`.slice(0, 1000),
};

function keychainValue(name) {
  try {
    return execFileSync("security", ["find-generic-password", "-s", name, "-w"], { encoding: "utf8" }).trim() || null;
  } catch {
    return null;
  }
}
const keychainToken = () => keychainValue("wikinews-deploy-token");

const adminToken = process.env.ADMIN_TOKEN || keychainValue("wikinews-admin-token") || "";
if (!adminToken && !dryRun) {
  throw new Error("ADMIN_TOKEN env var required (secret_text binding for __admin endpoints)");
}

const metadata = {
  main_module: "worker.mjs",
  compatibility_date: config.compatibility_date ?? "2026-12-25",
  cache_options: cacheOptions,
  ...(config.placement ? { placement: config.placement } : {}),
  // Derived from wrangler.jsonc (kv_namespaces/services/vars) plus the
  // injected ADMIN_TOKEN secret, which has no wrangler.jsonc entry
  // beyond `secrets.required`. Cron self-calls (purge + warm) must use
  // the SELF service binding: same-zone global fetch() to our own
  // workers.dev URL never invokes the handler.
  bindings: [
    ...(config.kv_namespaces ?? []).map((ns) => ({ type: "kv_namespace", name: ns.binding, namespace_id: ns.id })),
    ...Object.entries(config.vars ?? {}).map(([name, text]) => ({ type: "plain_text", name, text: String(text) })),
    { type: "secret_text", name: "ADMIN_TOKEN", text: adminToken },
    ...(config.services ?? []).map((s) => ({ type: "service", name: s.binding, service: s.service })),
    ...(config.ratelimits ?? []).map((r) => ({ type: "ratelimit", name: r.name, namespace_id: String(r.namespace_id), simple: r.simple })),
  ],
  annotations,
};

if (dryRun) {
  console.log(JSON.stringify({
    dryRun: true,
    bundleBytes: code.length,
    ...(sourceMap ? { sourceMapBytes: sourceMap.length } : {}),
    gitSha,
    gitSubject,
    dirty,
    renderVersion,
    site: SITE,
    crons: expectedCrons,
    ...(rollbackId ? { rollback: { strategy: "percentage", versions: [{ version_id: rollbackId, percentage: 100 }] } } : {}),
    metadata: { ...metadata, bindings: metadata.bindings.map((b) => ({ ...b, text: b.text ? "***" : undefined })) },
  }, null, 2));
  process.exit(0);
}

const token = process.env.CLOUDFLARE_API_TOKEN || keychainToken();
if (!token) {
  throw new Error("No Cloudflare API token: set CLOUDFLARE_API_TOKEN, or store a scoped token (Workers Scripts Read+Write) in Keychain item `wikinews-deploy-token`");
}

const api = async (method, path, body) => {
  const resp = await fetch(`https://api.cloudflare.com/client/v4${path}`, {
    method,
    headers: { Authorization: `Bearer ${token}`, ...(body ? { "content-type": "application/json" } : {}) },
    body: body ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(30_000),
  });
  const data = await resp.json();
  if (!resp.ok || !data.success) {
    throw new Error(`${method} ${path} failed: ${JSON.stringify(data.errors ?? data).slice(0, 500)}`);
  }
  return data.result;
};

/** Purge the wikinews edge tag via the Worker's own endpoint (fetch-context
 * purge evicts globally). Retried once; returns true only on HTTP ok. */
async function purgeWithRetry() {
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const purgeResp = await fetch(`${SITE}/__admin/purge`, {
        method: "POST",
        headers: { Authorization: `Bearer ${adminToken}`, "content-type": "application/json" },
        body: "{}",
        signal: AbortSignal.timeout(30_000),
      });
      const text = await purgeResp.text();
      if (purgeResp.ok) {
        console.log(`edge cache purge: HTTP ${purgeResp.status} ${text}`);
        return true;
      }
      console.error(`edge cache purge attempt ${attempt} failed: HTTP ${purgeResp.status} ${text.slice(0, 200)}`);
    } catch (e) {
      console.error(`edge cache purge attempt ${attempt} failed: ${String(e).slice(0, 200)}`);
    }
  }
  return false;
}

let accountId = process.env.CLOUDFLARE_ACCOUNT_ID;
if (!accountId) {
  const accounts = await api("GET", "/accounts");
  if (!Array.isArray(accounts) || accounts.length !== 1) {
    throw new Error(`Expected exactly one account, found ${accounts?.length}; set CLOUDFLARE_ACCOUNT_ID`);
  }
  accountId = accounts[0].id;
}

/** Post-deploy verification: the new version must actually be serving.
 * Polls /sw.js until its render version matches the deployed bundle
 * (propagation can lag), checks GET / and /__admin/status are reachable
 * (a 404 from / is acceptable — the no-news shell legitimately 404s
 * when both today and yesterday are missing on Wikipedia; only 5xx is
 * a failure), and asserts the cron schedules survived the upload
 * (they are a separate resource, not part of upload metadata). */
async function verifyDeployment(expectedRenderVersion) {
  const problems = [];
  if (expectedRenderVersion) {
    let seen = null;
    for (let attempt = 0; attempt < 12 && seen !== expectedRenderVersion; attempt++) {
      try {
        const swResp = await fetch(`${SITE}/sw.js`, { signal: AbortSignal.timeout(15_000) });
        if (swResp.ok) {
          seen = (await swResp.text()).match(/const CACHE = "wikinews-v([0-9a-f]+)"/)?.[1] ?? null;
        }
      } catch { /* retry until attempts exhausted */ }
      if (seen !== expectedRenderVersion && attempt < 11) {
        await new Promise((resolve) => setTimeout(resolve, 5000));
      }
    }
    if (seen !== expectedRenderVersion) {
      problems.push(`live /sw.js render version ${seen ?? "(unreadable)"} !== deployed ${expectedRenderVersion}`);
    } else {
      console.log(`verified live render version ${seen}`);
    }
  }
  try {
    const rootResp = await fetch(`${SITE}/`, { signal: AbortSignal.timeout(15_000) });
    await rootResp.text();
    if (rootResp.status >= 500) problems.push(`GET / returned ${rootResp.status}`);
    const stResp = await fetch(`${SITE}/__admin/status`, {
      headers: { Authorization: `Bearer ${adminToken}` },
      signal: AbortSignal.timeout(15_000),
    });
    if (!stResp.ok) {
      problems.push(`GET /__admin/status returned ${stResp.status}`);
    } else {
      const stBody = await stResp.json().catch(() => null);
      const todayUtc = new Date().toISOString().slice(0, 10);
      if (stBody?.today !== todayUtc) {
        problems.push(`GET /__admin/status today ${stBody?.today ?? "(missing)"} !== ${todayUtc}`);
      }
    }
  } catch (e) {
    problems.push(`live reachability check failed: ${String(e).slice(0, 200)}`);
  }
  try {
    const sched = await api("GET", `/accounts/${accountId}/workers/scripts/wikinews/schedules`);
    if (!Array.isArray(sched?.schedules)) {
      problems.push("cron schedule response missing schedules array");
    } else {
      const crons = sched.schedules.map((s) => s?.cron).filter(Boolean);
      for (const cron of expectedCrons) {
        if (!crons.includes(cron)) {
          problems.push(`cron schedule missing: ${cron} (live: ${crons.join(", ") || "none"})`);
        }
      }
    }
  } catch (e) {
    problems.push(`cron schedule check failed: ${String(e).slice(0, 300)}`);
  }
  if (problems.length) {
    throw new Error(`post-deploy verification failed:\n - ${problems.join("\n - ")}`);
  }
  console.log("post-deploy verification passed (render version, /, /__admin/status, cron schedules)");
}

// Rollback mode: redeploy a previous version at 100%, then purge.
if (rollbackId) {
  await api("PUT", `/accounts/${accountId}/workers/scripts/wikinews/deployments`, {
    strategy: "percentage",
    versions: [{ version_id: rollbackId, percentage: 100 }],
  });
  console.log(`rolled back to version ${rollbackId}`);
  if (!(await purgeWithRetry()) && !allowStale) {
    console.error("rollback live but edge purge failed; manual purge may be needed");
    process.exit(1);
  }
  try {
    await verifyDeployment(null);
  } catch (e) {
    console.error(String(e).slice(0, 1000));
    console.error("rollback is live; verification failed — investigate before the next deploy");
    if (!allowStale) process.exit(1);
  }
  process.exit(0);
}

// Record previous version (rollback target) and live render version before
// upload; both best-effort so a lookup failure never blocks the deploy.
let previousVersionId = null;
try {
  const deps = await api("GET", `/accounts/${accountId}/workers/scripts/wikinews/deployments`);
  previousVersionId = deps?.deployments?.[0]?.versions?.[0]?.version_id ?? null;
} catch (e) {
  console.error(`previous-version lookup failed (continuing): ${String(e).slice(0, 200)}`);
}
console.log(`previous version: ${previousVersionId ?? "(unknown)"}`);
let liveRenderVersion = null;
try {
  const swResp = await fetch(`${SITE}/sw.js`, { signal: AbortSignal.timeout(15_000) });
  liveRenderVersion = (await swResp.text()).match(/const CACHE = "wikinews-v([0-9a-f]+)"/)?.[1] ?? null;
} catch (e) {
  console.error(`live /sw.js lookup failed (will purge): ${String(e).slice(0, 200)}`);
}
const needsPurge = forcePurge || !liveRenderVersion || !renderVersion || liveRenderVersion !== renderVersion;

const form = new FormData();
form.append("metadata", new Blob([JSON.stringify(metadata)], { type: "application/json" }));
form.append("worker.mjs", new Blob([code], { type: "application/javascript+module" }), "worker.mjs");
if (sourceMap) {
  form.append("worker.mjs.map", new Blob([sourceMap], { type: "application/source-map" }), "worker.mjs.map");
}

const resp = await fetch(
  `https://api.cloudflare.com/client/v4/accounts/${accountId}/workers/scripts/wikinews`,
  { method: "PUT", headers: { Authorization: `Bearer ${token}` }, body: form, signal: AbortSignal.timeout(120_000) },
);
const data = await resp.json();
if (!resp.ok || !data.success) {
  throw new Error(`upload failed: ${JSON.stringify(data.errors ?? data).slice(0, 500)}`);
}
let versionId = data.result?.id ?? null;
try {
  const deps = await api("GET", `/accounts/${accountId}/workers/scripts/wikinews/deployments`);
  versionId = deps?.deployments?.[0]?.versions?.[0]?.version_id ?? versionId;
} catch (e) {
  console.error(`deployments lookup failed (continuing): ${String(e).slice(0, 200)}`);
}
console.log(`deployed version ${versionId} for git ${gitSha.slice(0, 9)} (${gitSubject}${dirty ? ", dirty" : ""})`);
// Script-settings are not part of the upload metadata: an API upload without
// them resets settings such as observability to defaults (observed live
// 2026-12-25: observability/traces turned off by annotated script deploys).
// Re-apply after every upload, but a settings failure must never skip the
// cache purge below (previous behaviour skipped it and still exited 0).
try {
  await api("PATCH", `/accounts/${accountId}/workers/scripts/wikinews/script-settings`, {
    observability: observabilitySettings,
  });
  console.log("observability + issues settings applied");
} catch (e) {
  console.error(`script-settings reapply failed (continuing to purge): ${String(e).slice(0, 300)}`);
}
// Cross-version caching serves old shells until TTL after an output-changing
// deploy; purge unless the render version is unchanged (output identical,
// cache stays warm). --force-purge overrides. Purge failure = nonzero exit
// (version is live) unless --allow-stale.
if (!needsPurge) {
  console.log(`render version unchanged (${renderVersion}); skipping edge purge (use --force-purge to flush)`);
} else if (!(await purgeWithRetry())) {
  console.error("edge cache purge failed after deploy; manual purge may be needed");
  if (!allowStale) process.exit(1);
}
// Verify the deployed version is actually serving before reporting
// success. Failure = nonzero exit (version is live) unless --allow-stale.
try {
  await verifyDeployment(renderVersion);
} catch (e) {
  console.error(String(e).slice(0, 1000));
  console.error("deployed version is live; verification failed — investigate before the next deploy");
  if (!allowStale) process.exit(1);
}

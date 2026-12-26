#!/usr/bin/env node
// Deploy the wikinews Worker via the Cloudflare API with git annotations
// (workers/commit_sha + workers/message on the new version).
//
// Why not `wrangler deploy`? Verified 2026-12-25: wrangler does not set
// commit annotations for local deploys (even with GITHUB_* env vars set);
// the version ends up with only {workers/triggered_by: version_upload}.
// This script sets annotations explicitly at upload time. Schedules and
// the workers.dev subdomain route are separate resources and persist
// across uploads (set them once via API/Wrangler; see PLAN.md).
//
// Auth (first match):
//   1. CLOUDFLARE_API_TOKEN env var
//   2. Wrangler OAuth token (~/.wrangler/config/default.toml, after `wrangler login`)
// Account: CLOUDFLARE_ACCOUNT_ID env var, else the sole account on the token.
// ADMIN_TOKEN env var is required (the secret_text binding for the
// __admin endpoints; uploads without it would drop the existing secret).
// Usage: ADMIN_TOKEN=... CLOUDFLARE_API_TOKEN=... node scripts/deploy.mjs [--dry-run]

import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, unlinkSync } from "node:fs";
import { tmpdir, homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const workerDir = join(root, "worker");
const dryRun = process.argv.includes("--dry-run");

const git = (...args) => execFileSync("git", args, { cwd: root, encoding: "utf8" }).trim();
const gitSha = git("rev-parse", "HEAD");
const gitSubject = git("log", "-1", "--pretty=%s");

const config = JSON.parse(readFileSync(join(workerDir, "wrangler.jsonc"), "utf8"));
const kvId = config.kv_namespaces?.find((n) => n.binding === "KV")?.id;
if (!kvId) throw new Error("KV binding not found in worker/wrangler.jsonc");

const tmpBundle = join(tmpdir(), `wikinews-bundle-${process.pid}.mjs`);
execFileSync(
  "npx",
  ["-y", "esbuild", "src/index.ts", "--bundle", "--format=esm", "--target=es2022", `--outfile=${tmpBundle}`],
  { cwd: workerDir, stdio: "inherit" },
);
const code = readFileSync(tmpBundle, "utf8");
unlinkSync(tmpBundle);

const annotations = {
  "workers/commit_sha": gitSha,
  "workers/message": `git ${gitSha.slice(0, 9)} ${gitSubject}`.slice(0, 1000),
};

function wranglerOauthToken() {
  const candidates = [
    join(homedir(), "Library/Preferences/.wrangler/config/default.toml"),
    join(homedir(), ".config/.wrangler/config/default.toml"),
  ];
  for (const p of candidates) {
    if (existsSync(p)) {
      const m = readFileSync(p, "utf8").match(/oauth_token\s*=\s*"([^"]+)"/);
      if (m) return m[1];
    }
  }
  return null;
}

const adminToken = process.env.ADMIN_TOKEN ?? "";
if (!adminToken && !dryRun) {
  throw new Error("ADMIN_TOKEN env var required (secret_text binding for __admin endpoints)");
}

const metadata = {
  main_module: "worker.mjs",
  compatibility_date: config.compatibility_date ?? "2026-12-25",
  cache_options: { enabled: true, cross_version_cache: true },
  placement: { mode: "smart" },
  bindings: [
    { type: "kv_namespace", name: "KV", namespace_id: kvId },
    { type: "secret_text", name: "ADMIN_TOKEN", text: adminToken },
  ],
  annotations,
};

if (dryRun) {
  console.log(JSON.stringify({
    dryRun: true,
    bundleBytes: code.length,
    gitSha,
    gitSubject,
    metadata: { ...metadata, bindings: metadata.bindings.map((b) => ({ ...b, text: b.text ? "***" : undefined })) },
  }, null, 2));
  process.exit(0);
}

const token = process.env.CLOUDFLARE_API_TOKEN || wranglerOauthToken();
if (!token) {
  throw new Error("No Cloudflare token: set CLOUDFLARE_API_TOKEN or run `wrangler login` first");
}

const api = async (method, path, body) => {
  const resp = await fetch(`https://api.cloudflare.com/client/v4${path}`, {
    method,
    headers: { Authorization: `Bearer ${token}`, ...(body ? { "content-type": "application/json" } : {}) },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = await resp.json();
  if (!resp.ok || !data.success) {
    throw new Error(`${method} ${path} failed: ${JSON.stringify(data.errors ?? data).slice(0, 500)}`);
  }
  return data.result;
};

let accountId = process.env.CLOUDFLARE_ACCOUNT_ID;
if (!accountId) {
  const accounts = await api("GET", "/accounts");
  if (!Array.isArray(accounts) || accounts.length !== 1) {
    throw new Error(`Expected exactly one account, found ${accounts?.length}; set CLOUDFLARE_ACCOUNT_ID`);
  }
  accountId = accounts[0].id;
}

const form = new FormData();
form.append("metadata", new Blob([JSON.stringify(metadata)], { type: "application/json" }));
form.append("worker.mjs", new Blob([code], { type: "application/javascript+module" }), "worker.mjs");

const resp = await fetch(
  `https://api.cloudflare.com/client/v4/accounts/${accountId}/workers/scripts/wikinews`,
  { method: "PUT", headers: { Authorization: `Bearer ${token}` }, body: form },
);
const data = await resp.json();
if (!resp.ok || !data.success) {
  throw new Error(`upload failed: ${JSON.stringify(data.errors ?? data).slice(0, 500)}`);
}
// Script-settings are not part of the upload metadata: an API upload without
// them resets settings such as observability to defaults (observed live
// 2026-12-25: observability/traces turned off by annotated script deploys).
// Re-apply the config-declared settings after every upload.
{
  await api("PATCH", `/accounts/${accountId}/workers/scripts/wikinews/script-settings`, {
    observability: {
      enabled: true,
      issues: { enabled: true },
      traces: { enabled: true, head_sampling_rate: 1 },
    },
  });
  console.log("observability + issues settings applied");
}
const deps = await api("GET", `/accounts/${accountId}/workers/scripts/wikinews/deployments`);
const versionId = deps?.deployments?.[0]?.versions?.[0]?.version_id ?? data.result?.id;
console.log(`deployed version ${versionId} for git ${gitSha.slice(0, 9)} (${gitSubject})`);
// Cross-version Workers Caching serves old shells until TTL after a deploy;
// purge the wikinews tag via the Worker's own endpoint (fetch-context purge
// evicts, unlike the scheduled-handler purge). Non-fatal: version is live.
try {
  const purgeResp = await fetch("https://wikinews.ford-red.workers.dev/__admin/purge", {
    method: "POST",
    headers: { Authorization: `Bearer ${adminToken}`, "content-type": "application/json" },
    body: "{}",
  });
  console.log(`edge cache purge: HTTP ${purgeResp.status} ${await purgeResp.text()}`);
} catch (e) {
  console.error(`edge cache purge failed (manual purge may be needed): ${String(e).slice(0, 200)}`);
}

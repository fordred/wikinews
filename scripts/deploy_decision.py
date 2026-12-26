#!/usr/bin/env python3
"""Decide whether a main push needs a Cloudflare deploy.

Called as the first step of the `deploy` job in worker-ci. Resolves the
deployed commit from the live Worker version's `workers/commit_sha`
annotation (set by scripts/deploy.mjs at upload) and diffs it against
HEAD: deploy only when worker-affecting paths changed. Writes
`deploy=true|false` to $GITHUB_OUTPUT when set (GitHub Actions) and
always prints the decision. Exit 0 in all decision paths.

Fallbacks (mirroring the inline workflow logic this replaces): an
unresolvable deployed commit deploys (safer than missing a needed
deploy); a missing API token skips with a warning (manual deploys
remain the fallback).

Local use:
    CLOUDFLARE_API_TOKEN=... python3 scripts/deploy-decision.py
    python3 scripts/deploy-decision.py --deployed-sha <sha>   # no API call
HEAD comes from $HEAD_SHA else `git rev-parse HEAD`.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.request

API = "https://api.cloudflare.com/client/v4"
# Paths whose change alters the deployed Worker (bundle or metadata).
WORKER_PATH = re.compile(
    r"^(worker/src/|worker/wrangler\.jsonc$|worker/package(-lock)?\.json$|scripts/deploy\.mjs$)"
)


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def commit_exists(sha: str) -> bool:
    try:
        _git("rev-parse", "--verify", "--quiet", f"{sha}^{{commit}}")
        return True
    except subprocess.CalledProcessError:
        return False


def changed_paths(deployed: str, head: str) -> list[str]:
    out = _git("diff", "--name-only", deployed, head)
    return [line for line in out.splitlines() if line] if out else []


def deploy_needed(changed: list[str]) -> bool:
    return any(WORKER_PATH.match(path) for path in changed)


def _api_get(token: str, path: str, opener) -> dict:
    req = urllib.request.Request(
        API + path, headers={"Authorization": "Bearer " + token}
    )
    with opener(req, timeout=30) as resp:
        return json.loads(resp.read().decode())


def resolve_deployed_sha(token: str, opener=urllib.request.urlopen) -> str:
    """Live version's workers/commit_sha annotation, or "" on any failure."""
    try:
        accounts = _api_get(token, "/accounts", opener)["result"] or []
        if len(accounts) != 1:
            return ""
        acct = accounts[0]["id"]
        deps = _api_get(
            token, f"/accounts/{acct}/workers/scripts/wikinews/deployments", opener
        )["result"]
        version_id = deps["deployments"][0]["versions"][0]["version_id"]
        ver = _api_get(
            token,
            f"/accounts/{acct}/workers/scripts/wikinews/versions/{version_id}",
            opener,
        )["result"]
        return (ver.get("annotations") or {}).get("workers/commit_sha", "") or ""
    except Exception:
        return ""


def decide(head_sha: str, token: str | None = None, deployed_sha: str | None = None):
    """Return (deploy, deployed_sha, changed_paths, reason)."""
    if deployed_sha is None:
        if not token:
            return False, "", [], "CLOUDFLARE_API_TOKEN not set; skipping (manual deploy fallback)"
        deployed_sha = resolve_deployed_sha(token)
    if not deployed_sha or not commit_exists(deployed_sha):
        return True, deployed_sha, [], (
            f"deployed commit {deployed_sha or 'unknown'} not resolvable; deploying"
        )
    if deployed_sha == head_sha:
        return False, deployed_sha, [], "head already deployed"
    changed = changed_paths(deployed_sha, head_sha)
    if deploy_needed(changed):
        return True, deployed_sha, changed, "worker-affecting paths changed; deploying"
    return False, deployed_sha, changed, "no worker-affecting paths changed; skipping deploy"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--deployed-sha",
        default=None,
        help="skip the Cloudflare API lookup and use this deployed commit",
    )
    args = parser.parse_args(argv)
    head_sha = os.environ.get("HEAD_SHA") or _git("rev-parse", "HEAD")
    deploy, deployed_sha, changed, reason = decide(
        head_sha,
        token=os.environ.get("CLOUDFLARE_API_TOKEN"),
        deployed_sha=args.deployed_sha,
    )
    print(f"deployed commit: {deployed_sha or 'unknown'}")
    if changed:
        print("changed since deployed commit:")
        for path in changed:
            print(f"  {path}")
    print(reason)
    value = "true" if deploy else "false"
    print(f"deploy={value}")
    output = os.environ.get("GITHUB_OUTPUT")
    if output:
        with open(output, "a", encoding="utf8") as fh:
            fh.write(f"deploy={value}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Assert deploy.mjs dry-run metadata matches worker/wrangler.jsonc.

CI step (worker-ci `test` job) and local pre-push check:

    npm ci --prefix worker
    python3 scripts/check_deploy_parity.py

Runs `node scripts/deploy.mjs --dry-run --allow-dirty` (prints the exact
upload metadata without uploading; needs worker/node_modules esbuild)
and asserts the metadata is DERIVED from wrangler.jsonc, never
hand-mirrored in deploy.mjs: a drifted binding/cache/cron value would
silently ship a different Worker config than the one under test.
Optional argv[1]: read a saved dry-run JSON instead of spawning deploy.
"""

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SITE = "https://wikinews.ford-red.workers.dev"


def check(dry: dict, config: dict) -> None:
    """Raise AssertionError on any drift between dry-run metadata and config."""
    meta = dry["metadata"]
    bindings = {b["name"]: b for b in meta["bindings"]}
    kv_cfg = next(n for n in config["kv_namespaces"] if n["binding"] == "KV")
    assert bindings["KV"] == {
        "type": "kv_namespace",
        "name": "KV",
        "namespace_id": kv_cfg["id"],
    }, bindings.get("KV")
    assert bindings["SELF"] == {
        "type": "service",
        "name": "SELF",
        "service": "wikinews",
    }, bindings.get("SELF")
    assert bindings["ADMIN_TOKEN"]["type"] == "secret_text", bindings.get("ADMIN_TOKEN")
    rl_cfg = config["ratelimits"][0]
    assert bindings["ADMIN_LIMITER"] == {
        "type": "ratelimit",
        "name": rl_cfg["name"],
        "namespace_id": str(rl_cfg["namespace_id"]),
        "simple": rl_cfg["simple"],
    }, bindings.get("ADMIN_LIMITER")
    assert meta["cache_options"] == {
        "enabled": config["cache"]["enabled"],
        "cross_version_cache": config["cache"]["cross_version_cache"],
    }, meta["cache_options"]
    assert meta.get("placement") == config.get("placement"), meta.get("placement")
    assert meta["compatibility_date"] == config["compatibility_date"], meta.get(
        "compatibility_date"
    )
    assert dry["crons"] == config["triggers"]["crons"], dry.get("crons")
    assert dry["site"] == SITE, dry.get("site")


def load_dry_run() -> dict:
    out = subprocess.run(
        ["node", str(ROOT / "scripts/deploy.mjs"), "--dry-run", "--allow-dirty"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return json.loads(out)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if argv:
        dry = json.loads(Path(argv[0]).read_text(encoding="utf8"))
    else:
        dry = load_dry_run()
    config = json.loads((ROOT / "worker/wrangler.jsonc").read_text(encoding="utf8"))
    check(dry, config)
    print("deploy dry-run metadata parity OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())

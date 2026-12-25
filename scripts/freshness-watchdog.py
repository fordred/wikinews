#!/usr/bin/env python3
"""Compare live wikinews revids against Wikipedia; purge cache on drift.

Backstop only — the Worker's own 1-minute cron is the primary
invalidator. This catches silent cron/cache failures. Requires
WIKINEWS_ADMIN_TOKEN in the environment when drift is found.
"""

import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

SITE = "https://wikinews.ford-red.workers.dev"
UA = {"User-Agent": "wikinews-watchdog/1.0 (github actions; ford.red@gmail.com)"}


def get(url: str, headers: dict | None = None) -> str:
    req = urllib.request.Request(url, headers={**UA, **(headers or {})})
    with urllib.request.urlopen(req, timeout=30) as resp:  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected # nosec B310
        return resp.read().decode()


def live_revid(slug: str) -> int | None:
    try:
        body = get(f"{SITE}/{slug}")
    except urllib.error.HTTPError:
        return None
    m = re.search(r'wikinews-revid" content="(\d+)"', body)
    return int(m.group(1)) if m else None


def wiki_revid(title: str) -> int | None:
    qs = urllib.parse.urlencode(
        {
            "action": "query",
            "prop": "revisions",
            "rvprop": "ids",
            "format": "json",
            "formatversion": 2,
            "titles": title,
        }
    )
    page = json.loads(get(f"https://en.wikipedia.org/w/api.php?{qs}"))["query"]["pages"][0]
    revs = page.get("revisions") or []
    return revs[0]["revid"] if revs else None


def main() -> int:
    now = datetime.now(timezone.utc)
    drift: list[str] = []
    for delta in (0, 1):
        d = (now - timedelta(days=delta)).date()
        title = f"Portal:Current events/{d.year} {d.strftime('%B')} {d.day}"
        slug = f"{str(d.year)[2:]}{d.month:02d}{d.day:02d}"
        live = live_revid(slug)
        real = wiki_revid(title)
        print(f"{title}: live={live} wiki={real}")
        if real is not None and live != real:
            drift.append(d.isoformat())

    if not drift:
        print("no drift")
        return 0

    print(f"drift detected for {drift}; purging cache tags")
    token = os.environ.get("WIKINEWS_ADMIN_TOKEN")
    if not token:
        print("WIKINEWS_ADMIN_TOKEN not set; cannot purge")
        return 1
    body = json.dumps({"days": drift}).encode()
    req = urllib.request.Request(
        f"{SITE}/__admin/purge",
        data=body,
        method="POST",
        headers={**UA, "Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected # nosec B310
        print("purge:", resp.read().decode())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

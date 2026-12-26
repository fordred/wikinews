#!/usr/bin/env python3
"""Compare live wikinews revids against Wikipedia; purge cache on drift.

Backstop only — the Worker's own 1-minute cron is the primary
invalidator. This catches silent cron/cache failures and additionally
checks cron liveness via /__admin/status (meta:lastpoll): a dead cron
with no current-day edits otherwise looks exactly like "no drift".
Requires WIKINEWS_ADMIN_TOKEN in the environment to check liveness or
purge. Exit 0 = healthy or drift healed; 1 = degraded/dead cron (purged
if token present) or drift without a token; other errors raise.
"""

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

SITE = "https://wikinews.ford-red.workers.dev"
UA = {"User-Agent": "wikinews-watchdog/1.0 (github actions; ford.red@gmail.com)"}
MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)
# lastpoll heartbeat is written at most every 30 min (ingest.ts), so
# anything older than 45 min means the cron is not polling.
STALE_AFTER = timedelta(minutes=45)


def get(url: str, headers: dict | None = None) -> str:
    last_error: Exception | None = None
    for attempt in range(2):
        req = urllib.request.Request(url, headers={**UA, **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected # nosec B310
                return resp.read().decode()
        except urllib.error.HTTPError as e:
            if e.code < 500 or attempt == 1:
                raise
            last_error = e
        except urllib.error.URLError as e:
            last_error = e
            if attempt == 1:
                raise
        time.sleep(1)
    raise last_error  # type: ignore[misc]


def live_revid(slug: str) -> int | None:
    try:
        body = get(f"{SITE}/{slug}")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise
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
            "maxlag": 5,
        }
    )
    payload = json.loads(get(f"https://en.wikipedia.org/w/api.php?{qs}"))
    if "error" in payload:
        raise RuntimeError(f"Wikipedia API error: {payload['error']}")
    page = payload["query"]["pages"][0]
    revs = page.get("revisions") or []
    return revs[0]["revid"] if revs else None


def title_for_date(d) -> str:
    # Explicit English month names: strftime('%B') follows LC_TIME and
    # would silently miss every Wikipedia title in a non-English locale.
    return f"Portal:Current events/{d.year} {MONTHS[d.month - 1]} {d.day}"


def slug_for_date(d) -> str:
    return f"{str(d.year)[2:]}{d.month:02d}{d.day:02d}"


def fetch_status(token: str) -> dict | None:
    try:
        body = get(f"{SITE}/__admin/status", headers={"Authorization": f"Bearer {token}"})
        parsed = json.loads(body)
        return parsed if isinstance(parsed, dict) else None
    except Exception as e:  # HTTP (incl. 503 KV-down), network, bad JSON
        print(f"status check failed: {e}")
        return None


def liveness(status: dict | None, now: datetime) -> tuple[bool, bool, str]:
    """(stale, degraded, reason) from a /__admin/status payload."""
    if status is None:
        return True, False, "status endpoint unavailable"
    last_poll = status.get("lastPoll")
    if not isinstance(last_poll, dict):
        return True, False, "no lastPoll recorded"
    at_raw = last_poll.get("at")
    stale = True
    if isinstance(at_raw, str):
        try:
            at = datetime.fromisoformat(at_raw.replace("Z", "+00:00"))
            stale = (now - at) > STALE_AFTER
        except ValueError:
            stale = True
    degraded = bool(last_poll.get("rcError") or last_poll.get("kvError")) or last_poll.get("forcedOk") is False
    if stale:
        reason = f"lastPoll stale (at={at_raw})"
    elif degraded:
        reason = f"lastPoll degraded (rcError={last_poll.get('rcError')!r} kvError={last_poll.get('kvError')!r} forcedOk={last_poll.get('forcedOk')!r})"
    else:
        reason = "cron healthy"
    return stale, degraded, reason


def decide(has_drift: bool, stale: bool, degraded: bool) -> tuple[bool, int]:
    """(purge_needed, exit_code): drift alone heals to 0; a stale/degraded
    cron alerts (1) even after purging, since the cause is still live."""
    if not has_drift and not stale and not degraded:
        return False, 0
    return True, (1 if (stale or degraded) else 0)


def main() -> int:
    now = datetime.now(timezone.utc)
    drift: list[str] = []
    for delta in (0, 1):
        d = (now - timedelta(days=delta)).date()
        title = title_for_date(d)
        slug = slug_for_date(d)
        live = live_revid(slug)
        real = wiki_revid(title)
        print(f"{title}: live={live} wiki={real}")
        if real is not None and live != real:
            drift.append(d.isoformat())

    token = os.environ.get("WIKINEWS_ADMIN_TOKEN")
    if token:
        stale, degraded, reason = liveness(fetch_status(token), now)
    else:
        stale, degraded, reason = False, False, "no token: liveness unchecked"
    print(f"liveness: {reason}")

    purge_needed, exit_code = decide(bool(drift), stale, degraded)
    if not purge_needed:
        print("no drift, cron healthy")
        return 0

    if not token:
        print("WIKINEWS_ADMIN_TOKEN not set; cannot purge")
        return 1

    days = set(drift)
    payload: dict = {}
    if stale or degraded:
        for delta in (0, 1):
            days.add((now - timedelta(days=delta)).date().isoformat())
        payload["tags"] = ["current", "archive", "sitemap"]
    if days:
        payload["days"] = sorted(days)
    print(f"purging cache: {payload}")
    body = json.dumps(payload).encode()
    req = urllib.request.Request(
        f"{SITE}/__admin/purge",
        data=body,
        method="POST",
        headers={**UA, "Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as resp:  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected # nosec B310
        print("purge:", resp.read().decode())
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())

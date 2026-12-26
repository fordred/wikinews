"""Unit tests for freshness-watchdog decision logic (stdlib only).

Run: python3 -m unittest scripts.test_freshness_watchdog
     (or: python3 scripts/test_freshness_watchdog.py)
"""

import importlib.util
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "freshness_watchdog", Path(__file__).with_name("freshness-watchdog.py")
)
assert _spec is not None and _spec.loader is not None
wd = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wd)

NOW = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)


def status(last_poll):
    return {"lastPoll": last_poll}


class TitleTests(unittest.TestCase):
    def test_title_and_slug_fixed_english(self):
        d = datetime(2026, 1, 5).date()
        self.assertEqual(wd.title_for_date(d), "Portal:Current events/2026 January 5")
        self.assertEqual(wd.slug_for_date(d), "260105")
        d2 = datetime(2002, 12, 31).date()
        self.assertEqual(wd.title_for_date(d2), "Portal:Current events/2002 December 31")


class LivenessTests(unittest.TestCase):
    def test_fresh_healthy_poll(self):
        stale, degraded, _ = wd.liveness(status({"at": (NOW - timedelta(minutes=10)).isoformat()}), NOW)
        self.assertFalse(stale)
        self.assertFalse(degraded)

    def test_stale_poll(self):
        stale, degraded, reason = wd.liveness(status({"at": (NOW - timedelta(hours=2)).isoformat()}), NOW)
        self.assertTrue(stale)
        self.assertIn("stale", reason)

    def test_missing_lastpoll_is_stale(self):
        stale, _, _ = wd.liveness(status(None), NOW)
        self.assertTrue(stale)

    def test_unavailable_status_is_stale(self):
        stale, _, _ = wd.liveness(None, NOW)
        self.assertTrue(stale)

    def test_rc_error_is_degraded_not_stale(self):
        stale, degraded, _ = wd.liveness(
            status({"at": NOW.isoformat(), "rcError": "Wikipedia API error maxlag"}), NOW
        )
        self.assertFalse(stale)
        self.assertTrue(degraded)

    def test_forced_ok_false_is_degraded(self):
        _, degraded, _ = wd.liveness(status({"at": NOW.isoformat(), "forcedOk": False}), NOW)
        self.assertTrue(degraded)


class DecideTests(unittest.TestCase):
    def test_healthy_no_purge(self):
        self.assertEqual(wd.decide(False, False, False), (False, 0))

    def test_drift_only_purges_and_heals(self):
        self.assertEqual(wd.decide(True, False, False), (True, 0))

    def test_stale_cron_alerts(self):
        self.assertEqual(wd.decide(False, True, False), (True, 1))

    def test_degraded_alerts(self):
        self.assertEqual(wd.decide(False, False, True), (True, 1))


if __name__ == "__main__":
    unittest.main()

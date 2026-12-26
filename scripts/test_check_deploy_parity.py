"""Unit tests for check_deploy_parity.check (pure dict logic, no I/O)."""

import copy
import unittest

import check_deploy_parity as parity


def valid_pair():
    config = {
        "kv_namespaces": [{"binding": "KV", "id": "kv-id-1"}],
        "ratelimits": [
            {
                "name": "ADMIN_LIMITER",
                "namespace_id": "1001",
                "simple": {"limit": 100, "period": 60},
            }
        ],
        "cache": {"enabled": True, "cross_version_cache": True},
        "compatibility_date": "2026-12-25",
        "triggers": {"crons": ["* * * * *"]},
    }
    dry = {
        "metadata": {
            "bindings": [
                {"type": "kv_namespace", "name": "KV", "namespace_id": "kv-id-1"},
                {"type": "service", "name": "SELF", "service": "wikinews"},
                {"type": "secret_text", "name": "ADMIN_TOKEN", "text": "(redacted)"},
                {
                    "type": "ratelimit",
                    "name": "ADMIN_LIMITER",
                    "namespace_id": "1001",
                    "simple": {"limit": 100, "period": 60},
                },
            ],
            "cache_options": {"enabled": True, "cross_version_cache": True},
            "compatibility_date": "2026-12-25",
        },
        "crons": ["* * * * *"],
        "site": parity.SITE,
    }
    return dry, config


def binding(dry, name):
    return next(b for b in dry["metadata"]["bindings"] if b["name"] == name)


class ParityTests(unittest.TestCase):
    def test_valid_pair_passes(self):
        dry, config = valid_pair()
        parity.check(dry, config)  # must not raise

    def test_placement_match_and_mismatch(self):
        dry, config = valid_pair()
        config["placement"] = {"mode": "smart"}
        dry["metadata"]["placement"] = {"mode": "smart"}
        parity.check(dry, config)
        dry2, config2 = valid_pair()
        config2["placement"] = {"mode": "smart"}
        with self.assertRaises(AssertionError):
            parity.check(dry2, config2)

    def test_kv_id_drift(self):
        dry, config = valid_pair()
        binding(dry, "KV")["namespace_id"] = "other"
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_missing_self_binding(self):
        dry, config = valid_pair()
        dry["metadata"]["bindings"] = [
            b for b in dry["metadata"]["bindings"] if b["name"] != "SELF"
        ]
        # KeyError (direct dict access, same as the old inline asserts)
        # or AssertionError — either way it must fail loud, never pass.
        with self.assertRaises((AssertionError, KeyError)):
            parity.check(dry, config)

    def test_admin_token_must_be_secret_text(self):
        dry, config = valid_pair()
        binding(dry, "ADMIN_TOKEN")["type"] = "plain_text"
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_ratelimit_drift(self):
        dry, config = valid_pair()
        binding(dry, "ADMIN_LIMITER")["simple"] = {"limit": 10, "period": 60}
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_cache_options_drift(self):
        dry, config = valid_pair()
        dry["metadata"]["cache_options"]["cross_version_cache"] = False
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_compat_date_drift(self):
        dry, config = valid_pair()
        dry["metadata"]["compatibility_date"] = "2026-01-01"
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_cron_drift(self):
        dry, config = valid_pair()
        dry["crons"] = []
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_site_drift(self):
        dry, config = valid_pair()
        dry["site"] = "https://example.com"
        with self.assertRaises(AssertionError):
            parity.check(dry, config)

    def test_config_side_drift_also_caught(self):
        dry, config = valid_pair()
        config["kv_namespaces"][0]["id"] = "changed-in-config"
        with self.assertRaises(AssertionError):
            parity.check(dry, config)
        dry2, config2 = valid_pair()
        mutated = copy.deepcopy(config2)
        mutated["cache"]["cross_version_cache"] = False
        with self.assertRaises(AssertionError):
            parity.check(dry2, mutated)


if __name__ == "__main__":
    unittest.main()

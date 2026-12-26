"""Unit tests for deploy_decision (scripts/deploy_decision.py).

The decision matrix is tested with the git/API seams patched out; the
path filter and SHA-resolution chain are tested directly (fake opener,
no network).
"""

import json
import os
import subprocess
import tempfile
import unittest
from unittest import mock

import deploy_decision as dd

HEAD = "b" * 40
DEPLOYED = "a" * 40


class DeployNeededTests(unittest.TestCase):
    def test_worker_paths_match(self):
        for path in (
            "worker/src/index.ts",
            "worker/src/nested/render.ts",
            "worker/wrangler.jsonc",
            "worker/package.json",
            "worker/package-lock.json",
            "scripts/deploy.mjs",
        ):
            self.assertTrue(dd.deploy_needed([path]), path)

    def test_non_worker_paths_do_not_match(self):
        for path in (
            "PLAN.md",
            "README.md",
            "scripts/freshness-watchdog.py",
            "scripts/deploy_decision.py",
            "worker/test/serve.test.ts",  # tests don't change the bundle
            "worker/package.json.bak",
            ".github/workflows/worker-ci.yml",
            "xworker/src/index.ts",
        ):
            self.assertFalse(dd.deploy_needed([path]), path)

    def test_empty_and_mixed(self):
        self.assertFalse(dd.deploy_needed([]))
        self.assertTrue(dd.deploy_needed(["PLAN.md", "worker/src/index.ts"]))


class _FakeResp:
    def __init__(self, payload):
        self._body = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self):
        return self._body


def _fake_opener(routes, seen=None):
    def opener(req, timeout=None):
        if seen is not None:
            seen.append(req.full_url)
        for suffix, payload in routes.items():
            if req.full_url.endswith(suffix):
                return _FakeResp(payload)
        raise AssertionError(f"unexpected API path: {req.full_url}")

    return opener


class ResolveDeployedShaTests(unittest.TestCase):
    def test_chain_returns_annotation_sha(self):
        seen = []
        opener = _fake_opener(
            {
                "/accounts": {"result": [{"id": "acct1"}]},
                "/deployments": {
                    "result": {"deployments": [{"versions": [{"version_id": "v1"}]}]}
                },
                "/versions/v1": {
                    "result": {"annotations": {"workers/commit_sha": DEPLOYED}}
                },
            },
            seen,
        )
        self.assertEqual(dd.resolve_deployed_sha("tok", opener), DEPLOYED)
        self.assertTrue(any("/versions/v1" in url for url in seen))

    def test_missing_annotation_returns_empty(self):
        opener = _fake_opener(
            {
                "/accounts": {"result": [{"id": "acct1"}]},
                "/deployments": {
                    "result": {"deployments": [{"versions": [{"version_id": "v1"}]}]}
                },
                "/versions/v1": {"result": {}},
            }
        )
        self.assertEqual(dd.resolve_deployed_sha("tok", opener), "")

    def test_multiple_accounts_returns_empty(self):
        opener = _fake_opener({"/accounts": {"result": [{"id": "a"}, {"id": "b"}]}})
        self.assertEqual(dd.resolve_deployed_sha("tok", opener), "")

    def test_api_failure_returns_empty(self):
        def boom(req, timeout=None):
            raise OSError("network down")

        self.assertEqual(dd.resolve_deployed_sha("tok", boom), "")


class GitSeamTests(unittest.TestCase):
    def test_changed_paths_splits_output(self):
        done = subprocess.CompletedProcess([], 0, stdout="PLAN.md\nworker/src/index.ts\n")
        with mock.patch.object(dd.subprocess, "run", return_value=done):
            self.assertEqual(
                dd.changed_paths(DEPLOYED, HEAD), ["PLAN.md", "worker/src/index.ts"]
            )

    def test_commit_exists_false_on_git_failure(self):
        err = subprocess.CalledProcessError(1, ["git"])
        with mock.patch.object(dd.subprocess, "run", side_effect=err):
            self.assertFalse(dd.commit_exists(DEPLOYED))


class DecideTests(unittest.TestCase):
    def test_no_token_skips(self):
        deploy, _, _, reason = dd.decide(HEAD, token=None)
        self.assertFalse(deploy)
        self.assertIn("not set", reason)

    def test_unresolvable_deployed_deploys(self):
        with mock.patch.object(dd, "resolve_deployed_sha", return_value=""):
            deploy, _, _, reason = dd.decide(HEAD, token="tok")
        self.assertTrue(deploy)
        self.assertIn("not resolvable", reason)

    def test_unknown_commit_in_repo_deploys(self):
        with mock.patch.object(dd, "commit_exists", return_value=False):
            deploy, _, _, _ = dd.decide(HEAD, deployed_sha=DEPLOYED)
        self.assertTrue(deploy)

    def test_head_already_deployed_skips(self):
        with mock.patch.object(dd, "commit_exists", return_value=True):
            deploy, _, changed, _ = dd.decide(DEPLOYED, deployed_sha=DEPLOYED)
        self.assertFalse(deploy)
        self.assertEqual(changed, [])

    def test_worker_change_deploys_with_changed_list(self):
        with (
            mock.patch.object(dd, "commit_exists", return_value=True),
            mock.patch.object(dd, "changed_paths", return_value=["worker/src/index.ts"]),
        ):
            deploy, deployed, changed, _ = dd.decide(HEAD, deployed_sha=DEPLOYED)
        self.assertTrue(deploy)
        self.assertEqual(deployed, DEPLOYED)
        self.assertEqual(changed, ["worker/src/index.ts"])

    def test_docs_only_change_skips(self):
        with (
            mock.patch.object(dd, "commit_exists", return_value=True),
            mock.patch.object(dd, "changed_paths", return_value=["PLAN.md"]),
        ):
            deploy, _, _, _ = dd.decide(HEAD, deployed_sha=DEPLOYED)
        self.assertFalse(deploy)


class MainTests(unittest.TestCase):
    def test_writes_github_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_path = os.path.join(tmp, "out")
            env = {"HEAD_SHA": HEAD, "GITHUB_OUTPUT": out_path}
            with (
                mock.patch.object(
                    dd, "decide", return_value=(True, DEPLOYED, [], "deploying")
                ) as decide_mock,
                mock.patch.dict(os.environ, env, clear=False),
            ):
                self.assertEqual(dd.main([]), 0)
            decide_mock.assert_called_once()
            with open(out_path, encoding="utf8") as fh:
                self.assertEqual(fh.read(), "deploy=true\n")

    def test_deployed_sha_flag_passes_through(self):
        with (
            mock.patch.object(
                dd, "decide", return_value=(False, DEPLOYED, [], "skip")
            ) as decide_mock,
            mock.patch.dict(os.environ, {"HEAD_SHA": HEAD}, clear=False),
            mock.patch.dict(os.environ, {"GITHUB_OUTPUT": ""}, clear=False),
        ):
            # Empty GITHUB_OUTPUT must not be treated as a writable path.
            os.environ.pop("GITHUB_OUTPUT", None)
            self.assertEqual(dd.main(["--deployed-sha", DEPLOYED]), 0)
        self.assertEqual(decide_mock.call_args.kwargs["deployed_sha"], DEPLOYED)


if __name__ == "__main__":
    unittest.main()

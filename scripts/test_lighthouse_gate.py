"""Unit tests for lighthouse_gate (fixture dicts shaped like LH output)."""

import unittest

import lighthouse_gate as gate


def result(scores=None, audits=None, url="https://example.test/"):
    scores = scores or {
        "performance": 1.0,
        "accessibility": 1.0,
        "best-practices": 1.0,
        "seo": 1.0,
    }
    return {
        "finalDisplayedUrl": url,
        "categories": {name: {"score": score} for name, score in scores.items()},
        "audits": audits or {},
    }


class GateTests(unittest.TestCase):
    def test_all_pass(self):
        passed, lines = gate.evaluate(result())
        self.assertTrue(passed)
        self.assertTrue(any("performance: 100" in line for line in lines))

    def test_category_below_threshold_fails(self):
        passed, lines = gate.evaluate(result(scores={"performance": 0.89, **{k: 1.0 for k in ("accessibility", "best-practices", "seo")}}))
        self.assertFalse(passed)
        self.assertTrue(any("category performance" in line for line in lines))

    def test_category_none_fails(self):
        scores = {k: 1.0 for k in gate.CATEGORIES}
        scores["seo"] = None
        passed, _ = gate.evaluate(result(scores=scores))
        self.assertFalse(passed)

    def test_zero_binary_audit_fails(self):
        audits = {
            "errors-in-console": {
                "score": 0,
                "scoreDisplayMode": "binary",
                "title": "Browser errors were logged to the console",
            }
        }
        passed, lines = gate.evaluate(result(audits=audits))
        self.assertFalse(passed)
        self.assertTrue(any("errors-in-console" in line for line in lines))

    def test_zero_numeric_audit_fails(self):
        audits = {
            "total-blocking-time": {
                "score": 0,
                "scoreDisplayMode": "numeric",
                "title": "Total blocking time",
            }
        }
        passed, _ = gate.evaluate(result(audits=audits))
        self.assertFalse(passed)

    def test_zero_informative_and_manual_audits_ignored(self):
        audits = {
            "lcp-breakdown": {
                "score": 0,
                "scoreDisplayMode": "informative",
                "title": "LCP breakdown",
            },
            "tap-targets": {
                "score": None,
                "scoreDisplayMode": "manual",
                "title": "Tap targets",
            },
            "image-aspect-ratio": {
                "score": 0,
                "scoreDisplayMode": "notApplicable",
                "title": "Image aspect ratio",
            },
        }
        passed, _ = gate.evaluate(result(audits=audits))
        self.assertTrue(passed)

    def test_unwrap_lh12_and_lh13_shapes(self):
        bare = result()
        self.assertIs(gate.unwrap(bare), bare)
        wrapped = {"lighthouseResult": bare}
        self.assertIs(gate.unwrap(wrapped), bare)


if __name__ == "__main__":
    unittest.main()

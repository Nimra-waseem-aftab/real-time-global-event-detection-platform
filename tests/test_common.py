"""Unit tests for the pure logic in app/common.py.

Run from the project root:  python -m unittest discover -s tests -v
No network, Kafka, Spark or MongoDB needed.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from common import (category, cluster_headlines, parse, severity,
                    spike_alerts, trending_terms)


def gdelt_row(**overrides):
    """A synthetic 61-column GDELT events row (only fields we read are set)."""
    f = [""] * 61
    f[0] = "1234567890"          # GlobalEventID
    f[28] = "19"                 # EventRootCode: fight -> Conflict
    f[30] = "-9.5"               # GoldsteinScale
    f[33] = "42"                 # NumArticles
    f[34] = "-6.25"              # AvgTone
    f[52] = "Lahore, Punjab, Pakistan"   # ActionGeo_FullName
    f[56], f[57] = "31.55", "74.34"      # lat / lon
    f[59] = "20261225120000"     # DATEADDED
    f[60] = "https://example.com/story"  # SOURCEURL
    for i, v in overrides.items():
        f[int(i)] = v
    return f


class TestParse(unittest.TestCase):
    def test_valid_row(self):
        rec = parse(gdelt_row())
        self.assertEqual(rec["id"], "1234567890")
        self.assertEqual(rec["category"], "Conflict")
        self.assertEqual(rec["severity"], "Critical")
        self.assertEqual(rec["country"], "Pakistan")
        self.assertEqual(rec["articles"], 42)
        self.assertAlmostEqual(rec["lat"], 31.55)

    def test_missing_location_rejected(self):
        self.assertIsNone(parse(gdelt_row(**{"56": "", "57": ""})))

    def test_wrong_column_count_rejected(self):
        self.assertIsNone(parse(["only", "three", "fields"]))

    def test_garbage_numbers_rejected(self):
        self.assertIsNone(parse(gdelt_row(**{"30": "not-a-number"})))


class TestLabels(unittest.TestCase):
    def test_category_boundaries(self):
        self.assertEqual(category(1), "Diplomacy")
        self.assertEqual(category(5), "Diplomacy")
        self.assertEqual(category(6), "Cooperation")
        self.assertEqual(category(9), "Tension")
        self.assertEqual(category(14), "Protest")
        self.assertEqual(category(20), "Conflict")

    def test_severity_boundaries(self):
        self.assertEqual(severity(-10), "Critical")
        self.assertEqual(severity(-9), "Critical")
        self.assertEqual(severity(-5), "High")
        self.assertEqual(severity(-0.1), "Medium")
        self.assertEqual(severity(0), "Low")
        self.assertEqual(severity(8), "Low")


class TestAnalytics(unittest.TestCase):
    def test_trending_terms_counts_once_per_headline(self):
        terms = dict(trending_terms([
            "Pakistan election commission announces election schedule",
            "Election turnout rises across Pakistan",
        ]))
        self.assertEqual(terms["election"], 2)   # not 3: once per headline
        self.assertEqual(terms["pakistan"], 2)

    def test_cluster_headlines_groups_similar(self):
        articles = [
            {"title": "Floods displace thousands in Punjab province"},
            {"title": "Punjab floods displace thousands of families"},
            {"title": "Stock market hits record high on tech rally"},
        ]
        groups = cluster_headlines(articles)
        self.assertEqual(len(groups), 1)
        self.assertEqual(len(groups[0]), 2)

    def test_spike_alerts(self):
        alerts = spike_alerts({
            "Conflict": [100] * 10 + [200],     # 2x baseline, >= 50 -> alert
            "Diplomacy": [100] * 10 + [120],    # only 1.2x -> no alert
            "Protest": [10] * 10 + [40],        # 4x but < 50 -> no alert
            "Tension": [100, 100, 500],         # < 6 baseline hours -> no alert
        })
        self.assertEqual([a["topic"] for a in alerts], ["Conflict"])
        self.assertEqual(alerts[0]["baseline"], 100.0)


if __name__ == "__main__":
    unittest.main()

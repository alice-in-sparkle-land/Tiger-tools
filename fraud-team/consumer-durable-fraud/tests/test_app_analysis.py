import unittest
from fraud.app_analysis import diagnose, local_aggregate, dashboard
from fraud.app_fixture import synthetic_inputs


class ApplicationTests(unittest.TestCase):
    def setUp(self):
        self.apps, self.hits = synthetic_inputs()
        self.groups = local_aggregate(self.apps, self.hits)

    def test_intersections(self):
        r = diagnose(self.groups, remove=["Device cluster", "Shared device"])
        a, b = (r["cards"][k] for k in r["removed"])
        self.assertEqual(a["overlap"]["Shared device"], 41)
        self.assertEqual(b["overlap"]["Device cluster"], 41)
        self.assertEqual(a["unique"]["n"], 0)
        self.assertEqual(b["unique"]["n"], 48)
        self.assertEqual(r["loss"]["n"], 70)
        self.assertEqual(r["hit"]["n"], 427)

    def test_missing(self):
        r = diagnose(self.groups, "Declined", ["Inactive"])
        self.assertEqual(r["population"]["mature"], 0)
        self.assertEqual(r["cards"]["Inactive"]["all"]["n"], 0)
        self.assertNotIn("<script>", dashboard(r, "<script>"))

    def test_grain(self):
        self.assertEqual(self.groups, local_aggregate(self.apps, self.hits + self.hits))
        with self.assertRaises(ValueError):
            local_aggregate(self.apps + self.apps, [])
        with self.assertRaises(ValueError):
            local_aggregate([], self.hits)

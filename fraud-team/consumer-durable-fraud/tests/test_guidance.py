import unittest
from contextlib import redirect_stdout
from io import StringIO

from fraud.guidance import QUESTIONS, interpret, plan, questionnaire


class GuideTests(unittest.TestCase):
    def test_unknown(self):
        with redirect_stdout(StringIO()) as log:
            result = plan(questionnaire(lambda _: "?"))
        self.assertFalse(result["backtest"])
        self.assertEqual(log.getvalue().count("NOT EVALUABLE"), 5)

    def test_partial(self):
        with redirect_stdout(StringIO()) as log:
            result = plan(dict(ledger=True, history=True, frozen=True, capacity=True,
                               fpd7=True, labels=True))
        self.assertEqual(result["horizons"], (7,))
        self.assertIn("bias", log.getvalue())

    def test_leakage(self):
        with redirect_stdout(StringIO()):
            result = plan(dict.fromkeys(QUESTIONS, True) | {"frozen": False})
        self.assertFalse(result["compare"])
        self.assertFalse(result["labels"])

    def test_missing_evidence(self):
        with redirect_stdout(StringIO()) as log:
            interpret(dict(has_labels=True, horizons=(30,), rows=[
                dict(family="portfolio", cohort="Synthetic", merchants=2,
                     resolved=0, loans=3, fpd30_mature=0)]))
        self.assertIn("INCONCLUSIVE", log.getvalue())
        self.assertIn("INSUFFICIENT", log.getvalue())

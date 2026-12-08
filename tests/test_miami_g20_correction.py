from datetime import date
import unittest

from helpers.miami_g20_correction import COUNTY_URL, correct_miami_g20


class MiamiG20CorrectionTest(unittest.TestCase):
    report = {
        "meta": {"generated_at": "2026-12-05T20:51:00Z"},
        "top_actions": ["If traveling Dec. 14–15, check G20 updates.", "Keep emergency numbers ready."],
        "whats_happening": ["The G20 summit is Dec. 14–15."],
        "incidents": [{"impact": "G20: Doral trolley suspended Dec. 14–15.", "type": "Transit"},
                      {"impact": "Unrelated road work"}],
        "opsec": {"contextual_tips": [{"tip": "Plan alternate routes during the G20 summit.",
                                      "why_now": "Trolley suspended Dec. 14–15."}]},
    }

    def test_updates_all_visible_sections_without_changing_report_age(self):
        result = correct_miami_g20(self.report, "miami", today=date(2026, 12, 8))
        self.assertIn("Dec. 10–16", result["top_actions"][0])
        self.assertIn("Dec. 10–15", result["incidents"][0]["impact"])
        self.assertEqual(result["incidents"][0]["url"], COUNTY_URL)
        self.assertIn("Dec. 10–15", result["opsec"]["contextual_tips"][0]["why_now"])
        for key in ("meta", "whats_happening"):
            self.assertEqual(result[key], self.report[key])
        self.assertEqual(result["incidents"][1], self.report["incidents"][1])
        self.assertIn("Dec. 14–15", self.report["incidents"][0]["impact"])
        self.assertEqual(result, correct_miami_g20(result, "miami", today=date(2026, 12, 8)))

    def test_other_cities_and_dates_are_unchanged(self):
        for city, day in (("new-york", 8), ("miami", 6), ("miami", 17)):
            self.assertIs(correct_miami_g20(self.report, city, today=date(2026, 12, day)), self.report)

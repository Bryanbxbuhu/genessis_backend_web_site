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

    def test_restores_g20_as_planned_guidance_in_fresh_report_without_incidents(self):
        report = {
            "priority_actions": ["Use routine personal-security precautions."],
            "incidents": [{"type": "Crime", "impact": "An unrelated incident."}],
            "opsec": {"contextual_tips": []},
            "sources": [{"name": "Other", "url": "https://example.org"}],
        }
        today = date(2026, 12, 8)
        result = correct_miami_g20(report, "miami", today=today)
        self.assertTrue(result["priority_actions"][0].startswith("Planned travel advisory:"))
        self.assertIn("Dec. 10–16", result["priority_actions"][0])
        self.assertIn("Dec. 10–15", result["priority_actions"][0])
        self.assertIn("summit is Dec. 14–15", result["priority_actions"][0])
        self.assertEqual(result["priority_actions"][1:], report["priority_actions"])
        self.assertEqual(result["incidents"], report["incidents"])
        self.assertEqual(result["opsec"], report["opsec"])
        self.assertEqual(result["sources"][-1]["url"], COUNTY_URL)
        self.assertEqual(result, correct_miami_g20(result, "miami", today=today))

    def test_collapses_duplicate_g20_priority_lines(self):
        report = {"top_actions": ["Check G20 updates.", "Use G20 detours.", "Unrelated."]}
        result = correct_miami_g20(report, "miami", today=date(2026, 12, 16))
        self.assertEqual(len(result["top_actions"]), 2)
        self.assertEqual(result["top_actions"][1], "Unrelated.")

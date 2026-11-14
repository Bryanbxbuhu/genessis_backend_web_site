"""Regression tests for feed ingestion: keyword matching, alert feeds, registry.

These cover sources that parsed correctly yet never produced an item, found
when auditing every configured feed in November 2026.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

import config
from news_relevance import compute_travel_relevance
from scripts.sync_supabase import fetch_rss_feed


def _is_ingested(title: str, locale: str) -> bool:
    relevance = compute_travel_relevance(title=title, summary="", locale=locale)
    return relevance["score"] >= config.INGEST_MIN_SCORE


class KeywordMatchingTests(TestCase):
    def test_japanese_keyword_matches_inside_unspaced_text(self):
        # No spaces surround 空港 or 欠航, so a word-boundary match never fired
        # and every Japanese-language Tokyo feed yielded zero items.
        self.assertTrue(_is_ingested("羽田空港で欠航相次ぐ 台風の影響", "ja"))

    def test_unrelated_japanese_headline_is_not_relevant(self):
        self.assertFalse(_is_ingested("新しい図書館が来月オープンします", "ja"))

    def test_czech_transit_disruption_is_relevant(self):
        self.assertTrue(_is_ingested("Praha Smíchov - Praha hl. n. - Omezení provozu", "cs"))

    def test_czech_accident_headline_is_relevant(self):
        self.assertTrue(_is_ingested("Nehoda tramvají v Praze: několik zraněných", "cs"))

    def test_unrelated_czech_headline_is_not_relevant(self):
        self.assertFalse(_is_ingested("Nová výstava v Národním muzeu potrvá do jara", "cs"))

    def test_english_word_boundaries_still_apply(self):
        # "rail" must not match inside "trailer".
        self.assertFalse(_is_ingested("New trailer released for the summer film", "en"))


def _cap_entry(area: str, colour: str, severity: str) -> str:
    return f"""
  <entry>
    <id>urn:test:{area}:{severity}</id>
    <title>{colour} Wind Warning issued for Greece - {area}</title>
    <published>2026-11-14T14:53:00Z</published>
    <updated>2026-11-14T14:53:00Z</updated>
    <cap:areaDesc>{area}</cap:areaDesc>
    <cap:event>{severity} Wind warning</cap:event>
    <cap:severity>{severity}</cap:severity>
    <cap:onset>2026-11-15T00:00:00+00:00</cap:onset>
    <cap:expires>2026-11-15T08:00:00+00:00</cap:expires>
  </entry>"""


METEOALARM_FEED = (
    '<?xml version="1.0" encoding="UTF-8"?>\n'
    '<feed xmlns="http://www.w3.org/2005/Atom" xmlns:cap="urn:oasis:names:tc:emergency:cap:1.2">\n'
    "  <title>MeteoAlarm</title>"
    + _cap_entry("Attiki", "Orange", "Severe")
    + _cap_entry("Attiki", "Yellow", "Moderate")
    + _cap_entry("Thraki", "Red", "Extreme")
    + "\n</feed>\n"
).encode("utf-8")


def _response(status: int, body: bytes = b"", headers: dict | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        status_code=status,
        content=body,
        url="https://feeds.example.test/feed",
        headers={"Content-Type": "application/atom+xml", **(headers or {})},
    )


def _fetch(responses: list, **kwargs) -> tuple[list, Mock]:
    session = Mock()
    session.get.side_effect = responses
    with patch("helpers.tls.system_trust_session", return_value=session):
        items = fetch_rss_feed("https://feeds.example.test/feed", "Test feed", "test_feed", **kwargs)
    return items, session


class AlertAreaFilterTests(TestCase):
    def test_only_severe_warnings_for_the_city_area_are_kept(self):
        items, _ = _fetch([_response(200, METEOALARM_FEED)], area_filter=["Attiki", "Attica"])
        # The yellow Attiki warning is routine and the red one is for Thraki.
        self.assertEqual([item.title for item in items], ["Orange Wind Warning issued for Greece - Attiki"])
        self.assertTrue(items[0].raw["official_alert_bypass"])
        self.assertIn("Severe Wind warning", items[0].summary)

    def test_without_area_filter_entries_use_the_keyword_filter(self):
        items, _ = _fetch([_response(200, METEOALARM_FEED)])
        self.assertEqual(items, [])


class RateLimitRetryTests(TestCase):
    @patch("scripts.sync_supabase.time.sleep")
    def test_rate_limited_feed_is_retried_once(self, sleep):
        responses = [_response(429, headers={"Retry-After": "2"}), _response(200, METEOALARM_FEED)]
        items, session = _fetch(responses, area_filter=["Attiki"])
        self.assertEqual(len(items), 1)
        self.assertEqual(session.get.call_count, 2)
        sleep.assert_called_once_with(2)

    @patch("scripts.sync_supabase.time.sleep")
    def test_persistent_rate_limit_fails_without_looping(self, sleep):
        items, session = _fetch([_response(429), _response(429)])
        self.assertEqual(items, [])
        self.assertEqual(session.get.call_count, 2)


class SourceRegistryTests(TestCase):
    def setUp(self):
        self.enabled = [source for source in config.SOURCES if source.get("enabled", True)]

    def test_no_enabled_source_uses_the_retired_meteoalarm_rss(self):
        retired = [s["source_key"] for s in self.enabled if "meteoalarm-legacy-rss" in s["url"]]
        self.assertEqual(retired, [])

    def test_country_wide_alert_feeds_are_narrowed_to_the_city(self):
        # Without a filter a city would receive every warning in its country.
        unfiltered = [
            s["source_key"]
            for s in self.enabled
            if "feeds.meteoalarm.org" in s["url"] and not s.get("area_filter")
        ]
        self.assertEqual(unfiltered, [])

    def test_city_languages_have_keyword_packs(self):
        # A city language without a pack silently scores local-language feeds
        # with English keywords only.
        builtin = {"en", "fr", "pt", "es", "de"}
        missing = {
            city_key: city["language"]
            for city_key, city in config.CITIES.items()
            if city.get("language") and city["language"] not in builtin | set(config.EXTRA_LOCALE_KEYWORDS)
        }
        self.assertEqual(missing, {})

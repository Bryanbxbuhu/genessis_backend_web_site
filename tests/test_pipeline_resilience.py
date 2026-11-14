"""Regression tests for scheduled-pipeline failures seen in production.

Each class covers one failure mode from the November 2026 runs: transient
source-API errors, a quiet city failing the news preflight, Croatian feeds
yielding no items, and weather forecasts missing after a brief outage.
"""

from __future__ import annotations

import tempfile
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import MagicMock, Mock, patch

import config
from helpers.feed_sync_report import FeedSyncReporter
from helpers.http_retry import fetch_text_with_retry
from news_relevance import compute_travel_relevance
from travel_agent import ensure_city_news_ready

URL = "https://api.example.test/v1/data"


def _http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(URL, code, "error", {}, None)


def _response(body: bytes) -> MagicMock:
    response = MagicMock()
    response.__enter__.return_value.read.return_value = body
    return response


@patch("helpers.http_retry.time.sleep")
@patch("helpers.http_retry.urllib.request.urlopen")
class FetchTextWithRetryTests(TestCase):
    def test_rate_limit_is_retried_then_succeeds(self, urlopen, sleep):
        urlopen.side_effect = [_http_error(429), _response(b'{"ok": true}')]
        body = fetch_text_with_retry(URL, timeout=5, label="API", backoff_seconds=6)
        self.assertEqual(body, '{"ok": true}')
        sleep.assert_called_once_with(6)

    def test_timeout_is_retried_then_succeeds(self, urlopen, sleep):
        urlopen.side_effect = [TimeoutError("The read operation timed out"), _response(b"ok")]
        self.assertEqual(fetch_text_with_retry(URL, timeout=5, label="API"), "ok")
        self.assertEqual(urlopen.call_count, 2)

    def test_client_error_is_not_retried(self, urlopen, sleep):
        urlopen.side_effect = _http_error(404)
        with self.assertRaises(urllib.error.HTTPError):
            fetch_text_with_retry(URL, timeout=5, label="API")
        urlopen.assert_called_once()
        sleep.assert_not_called()

    def test_exhausted_retries_raise_the_last_error(self, urlopen, sleep):
        urlopen.side_effect = _http_error(503)
        with self.assertRaises(urllib.error.HTTPError):
            fetch_text_with_retry(URL, timeout=5, label="API", attempts=3)
        self.assertEqual(urlopen.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    def test_non_https_url_is_rejected(self, urlopen, sleep):
        with self.assertRaises(ValueError):
            fetch_text_with_retry("http://api.example.test/", timeout=5, label="API")
        urlopen.assert_not_called()


def _datastore(*results: list) -> tuple[SimpleNamespace, Mock]:
    """Datastore whose feed_items query returns each result list in turn."""
    query = Mock()
    for method in ("select", "eq", "gte", "is_", "limit"):
        getattr(query, method).return_value = query
    query.execute.side_effect = [SimpleNamespace(data=rows) for rows in results]
    client = Mock()
    client.table.return_value = query
    return SimpleNamespace(client=client), query


class NewsPreflightTests(TestCase):
    def test_recently_published_item_passes(self):
        datastore, query = _datastore([{"id": "a"}])
        self.assertTrue(ensure_city_news_ready(datastore, "dubrovnik"))
        self.assertEqual(query.execute.call_count, 1)

    def test_quiet_city_passes_when_sync_stored_older_items(self):
        # Dubrovnik on 2026-11-14: the sync stored ten embassy alerts, all
        # published more than 30 days earlier, and no newer local news.
        datastore, query = _datastore([], [{"id": "a"}])
        self.assertTrue(ensure_city_news_ready(datastore, "dubrovnik"))
        query.is_.assert_not_called()

    def test_unsynced_city_still_fails(self):
        datastore, _ = _datastore([], [])
        self.assertFalse(ensure_city_news_ready(datastore, "dubrovnik"))


class CroatianKeywordTests(TestCase):
    def _is_ingested(self, title: str) -> bool:
        relevance = compute_travel_relevance(title=title, summary="", locale="hr")
        return relevance["score"] >= config.INGEST_MIN_SCORE

    def test_croatian_pack_is_registered(self):
        # sync_supabase only applies a city's language when a pack exists.
        self.assertIn("hr", config.EXTRA_LOCALE_KEYWORDS)

    def test_traffic_accident_headline_is_relevant(self):
        self.assertTrue(
            self._is_ingested(
                "VIDEO Kaos na magistrali prema Dubrovniku: teška prometna nesreća kod Ratca, ima ozlijeđenih"
            )
        )

    def test_earthquake_headline_is_relevant(self):
        self.assertTrue(self._is_ingested("Umjeren potres s epicentrom u moru kod Lastova"))

    def test_lifestyle_headline_is_not_relevant(self):
        self.assertFalse(
            self._is_ingested("Koje autohtone biljke posaditi u dubrovačkom đardinu? Evo što kaže stručnjak")
        )


CITY = {"name": "Tokyo, Japan", "latitude": 35.68, "longitude": 139.69, "timezone": "Asia/Tokyo"}


class WeatherSyncTests(TestCase):
    def setUp(self):
        from scripts.sync_supabase import sync_weather_forecast

        self.sync_weather_forecast = sync_weather_forecast
        self.reporter = FeedSyncReporter(Path(tempfile.gettempdir()))
        self.datastore = Mock()
        self.datastore.get_latest_weather_forecast.return_value = None
        self.datastore.upsert_weather_forecast.return_value = True

    def _run(self) -> bool:
        return self.sync_weather_forecast("tokyo", CITY, self.datastore, reporter=self.reporter)

    @patch("sources.open_meteo.fetch_open_meteo_forecast", return_value=[])
    def test_failed_fetch_is_reported_as_error(self, fetch):
        self.assertFalse(self._run())
        self.datastore.upsert_weather_forecast.assert_not_called()
        self.assertEqual(self.reporter.records[-1]["status"], "error")

    @patch("sources.open_meteo.fetch_open_meteo_forecast")
    def test_successful_fetch_is_stored(self, fetch):
        fetch.return_value = [SimpleNamespace(raw={"current": {"temperature_2m": 50.0}})]
        self.assertTrue(self._run())
        self.datastore.upsert_weather_forecast.assert_called_once()
        self.assertEqual(self.reporter.records[-1]["status"], "ok")

    @patch("sources.open_meteo.fetch_open_meteo_forecast")
    def test_fresh_forecast_is_not_refetched(self, fetch):
        self.datastore.get_latest_weather_forecast.return_value = {
            "fetched_at": datetime.now(timezone.utc).isoformat()
        }
        self.assertTrue(self._run())
        fetch.assert_not_called()
        self.assertEqual(self.reporter.records[-1]["status"], "skipped")


class WeatherRetryPassTests(TestCase):
    def test_only_cities_with_failed_weather_are_retried(self):
        import scripts.reset_and_sync as reset_and_sync

        def fake_sync_city(*, city_key, reporter, **_):
            status = "error" if city_key == "tokyo" else "ok"
            reporter.add_record(
                {"source_key": "open_meteo_forecast", "city_key": city_key, "status": status}
            )
            return True

        with patch.object(reset_and_sync, "get_datastore", return_value=Mock()), \
                patch.object(FeedSyncReporter, "write_reports", return_value=(Path("a"), Path("b"))), \
                patch("scripts.sync_supabase.fetch_canada_advisories", return_value=[]), \
                patch("scripts.sync_supabase.fetch_us_state_dept_advisories", return_value=[]), \
                patch("scripts.sync_supabase.sync_city", side_effect=fake_sync_city), \
                patch("scripts.sync_supabase.purge_stale_feed_items") as purge, \
                patch("scripts.sync_supabase.sync_weather_forecast", return_value=True) as retry:
            self.assertTrue(reset_and_sync.sync_all_cities(city_keys=["tokyo", "delhi"], region="asia"))

        retry.assert_called_once()
        self.assertEqual(retry.call_args.args[0], "tokyo")
        purge.assert_called_once()

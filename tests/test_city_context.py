from unittest import TestCase
from unittest.mock import Mock, patch

import config
from city_context import CityContextTool
from test_llm import completion


class WebsiteFallbackTests(TestCase):
    def setUp(self):
        self.tool = CityContextTool(datastore=Mock())
        self.tool._ddg_search_with_timeout = Mock(return_value=[
            {"href": "https://fixture.example/location", "title": "Fixture Rental", "body": "Official"},
        ])

    def tearDown(self):
        self.tool._session.close()

    @patch("city_context.time.sleep")
    def test_missing_website_uses_search_result(self, sleep):
        facilities = [{"name": "Fixture Rental"}]
        self.tool._enrich_facility_websites(facilities, "Fixture City", "car rental")
        self.assertEqual(facilities[0]["website"], "https://fixture.example/location")

    @patch("city_context.time.sleep")
    def test_existing_website_does_not_search(self, sleep):
        facilities = [{"name": "Fixture Rental", "website": "https://fixture.example/location"}]
        self.tool._enrich_facility_websites(facilities, "Fixture City", "car rental")
        self.tool._ddg_search_with_timeout.assert_not_called()

    @patch("city_context.time.sleep")
    def test_multiple_candidates_use_configured_model(self, sleep):
        self.tool.openai_client = Mock()
        self.tool.openai_client.chat.completions.create.return_value = completion(
            '{"website":"https://fixture.example/location"}'
        )
        self.tool._ddg_search_with_timeout.return_value.append(
            {"href": "https://other.example/location", "title": "Other", "body": "Other"}
        )
        facilities = [{"name": "Fixture Rental"}]
        self.tool._enrich_facility_websites(facilities, "Fixture City", "car rental")
        self.assertEqual(facilities[0]["website"], "https://fixture.example/location")
        self.assertEqual(self.tool.openai_client.chat.completions.create.call_args.kwargs["model"], config.OPENAI_MODEL)

    @patch("city_context.time.sleep")
    def test_rate_limit_retries_then_recovers(self, sleep):
        results = self.tool._ddg_search_with_timeout.return_value
        self.tool._ddg_search_with_timeout.side_effect = [RuntimeError("RateLimit"), results]
        facilities = [{"name": "Fixture Rental"}]
        self.tool._enrich_facility_websites(facilities, "Fixture City", "car rental")
        self.assertEqual(facilities[0]["website"], "https://fixture.example/location")
        self.assertEqual(self.tool._ddg_search_with_timeout.call_count, 2)


class OverpassMirrorTests(TestCase):
    """Regression for 2026-11-22: every city saved empty because only 2 of 3 mirrors were tried."""

    BBOX = [15.9, 43.6, 16.0, 43.7]
    PHARMACY = {"type": "node", "id": 1, "lat": 43.65, "lon": 15.95,
                "tags": {"amenity": "pharmacy", "name": "Ljekarna Fixture"}}

    def setUp(self):
        from city_context import OVERPASS_INSTANCES, _OVERPASS_HEALTH
        self.mirrors = OVERPASS_INSTANCES
        saved = dict(_OVERPASS_HEALTH, failed=set(_OVERPASS_HEALTH["failed"]))
        _OVERPASS_HEALTH.update(good=None, failed=set(), dead_sweeps=0)
        self.addCleanup(_OVERPASS_HEALTH.update, saved)
        self.tool = CityContextTool(datastore=Mock())
        self.calls = []

    def tearDown(self):
        self.tool._session.close()

    def _post_with(self, healthy, remark_on=()):
        def post(url, data=None, timeout=None):
            self.calls.append(url)
            if url not in healthy and url not in remark_on:
                raise ConnectionError(f"{url} down")
            resp = Mock()
            resp.raise_for_status.return_value = None
            if url in remark_on:
                resp.json.return_value = {"elements": [], "remark": "runtime error: Query timed out at line 3"}
            else:
                resp.json.return_value = {"elements": [self.PHARMACY]}
            return resp
        self.tool._session.post = post

    def test_every_finder_walks_all_mirrors(self):
        from city_context import _OVERPASS_HEALTH
        finders = {
            "find_hospitals": lambda: self.tool.find_hospitals(self.BBOX, city_name="Fixture"),
            "find_pharmacies": lambda: self.tool.find_pharmacies(self.BBOX, city_name="Fixture"),
            "find_rental_cars": lambda: self.tool.find_rental_cars(self.BBOX, city_name="Fixture"),
            "find_stores": lambda: self.tool.find_stores(self.BBOX, store_type="supermarket"),
        }
        self.tool._enrich_facility_websites = Mock()
        self.tool._ddg_coverage_check = Mock(side_effect=lambda facilities, *a, **k: facilities)
        for name, call in finders.items():
            with self.subTest(finder=name):
                _OVERPASS_HEALTH.update(good=None, failed=set(), dead_sweeps=0)
                self.calls.clear()
                self._post_with({self.mirrors[-1]})
                try:
                    call()
                except Exception:
                    pass  # result shaping is not under test here; the mirror walk is
                self.assertEqual(self.calls, list(self.mirrors))

    def test_server_side_timeout_remark_moves_to_next_mirror(self):
        self._post_with({self.mirrors[1]}, remark_on={self.mirrors[0]})
        found = self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.assertEqual(len(found), 1)
        self.assertEqual(self.calls, list(self.mirrors[:2]))

    @patch("city_context.time.sleep")
    def test_busy_mirror_is_retried_when_patience_is_set(self, sleep):
        attempts = []

        def post(url, data=None, timeout=None):
            attempts.append((url, timeout))
            resp = Mock()
            if len(attempts) < 3:
                resp.status_code = 502
                resp.headers = {}
                return resp
            resp.status_code = 200
            resp.raise_for_status.return_value = None
            resp.json.return_value = {"elements": [self.PHARMACY]}
            return resp

        self.tool._session.post = post
        with patch.dict("os.environ", {"OVERPASS_CAPACITY_RETRIES": "3", "OVERPASS_READ_TIMEOUT": "90"}):
            found = self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.assertEqual(len(found), 1)
        self.assertEqual([u for u, _ in attempts], [self.mirrors[0]] * 3)
        self.assertTrue(all(t == 90 for _, t in attempts))
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [15, 30])

    def test_busy_mirror_is_not_retried_by_default(self):
        def post(url, data=None, timeout=None):
            self.calls.append(url)
            resp = Mock()
            resp.status_code = 502
            resp.headers = {}
            return resp

        self.tool._session.post = post
        with patch.dict("os.environ", {}, clear=False):
            import os
            os.environ.pop("OVERPASS_CAPACITY_RETRIES", None)
            self.assertEqual(self.tool.find_pharmacies(self.BBOX, city_name="Fixture"), [])
        self.assertEqual(self.calls, list(self.mirrors))

    def test_success_resets_breaker(self):
        from city_context import _OVERPASS_HEALTH
        self._post_with(set())
        self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self._post_with({self.mirrors[0]})
        self.assertEqual(len(self.tool.find_pharmacies(self.BBOX, city_name="Fixture")), 1)
        self.assertEqual(_OVERPASS_HEALTH["dead_sweeps"], 0)

    def test_health_carries_over_to_a_new_tool(self):
        self._post_with({self.mirrors[-1]})
        self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.calls.clear()
        other = CityContextTool(datastore=Mock())
        self.addCleanup(other._session.close)
        other._session.post = self.tool._session.post
        other.find_pharmacies(self.BBOX, city_name="Fixture")
        self.assertEqual(self.calls, [self.mirrors[-1]])

    def test_last_mirror_is_reached_when_the_others_fail(self):
        self._post_with({self.mirrors[-1]})
        found = self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.assertEqual([p["name"] for p in found], ["Ljekarna Fixture"])
        self.assertEqual(self.calls, list(self.mirrors))

    def test_mirror_that_answered_is_tried_first_next_time(self):
        self._post_with({self.mirrors[-1]})
        self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.calls.clear()
        self.tool.find_pharmacies(self.BBOX, city_name="Fixture")
        self.assertEqual(self.calls, [self.mirrors[-1]])

    def test_overpass_is_skipped_after_three_dead_sweeps(self):
        self._post_with(set())
        for _ in range(5):
            self.assertEqual(self.tool.find_pharmacies(self.BBOX, city_name="Fixture"), [])
        self.assertEqual(len(self.calls), 3 * len(self.mirrors))


class SnapshotProtectionTests(TestCase):
    RESOLVED = {"lat": 43.65, "lon": 15.95, "bbox": [15.9, 43.6, 16.0, 43.7],
                "country_code": "HR", "display_name": "Fixture City, Croatia"}

    def _tool(self, existing):
        store = Mock()
        store.get_city_context.return_value = existing
        store.is_city_context_fresh.return_value = False
        tool = CityContextTool(datastore=store)
        tool.geocode_location = Mock(return_value=dict(self.RESOLVED))
        for name in ("find_hospitals", "find_pharmacies", "find_rental_cars", "find_stores"):
            setattr(tool, name, Mock(return_value=[]))
        tool._enrich_facility_websites = Mock()
        self.addCleanup(tool._session.close)
        return tool, store

    def test_outage_does_not_overwrite_stored_context(self):
        stale = Mock(context={"hospitals": [{"name": "Fixture General"}], "pharmacies": []})
        tool, store = self._tool(stale)
        ctx = tool.get_city_context("Fixture City", force_refresh=True, city_key="fixture")
        store.upsert_city_context.assert_not_called()
        self.assertEqual(ctx["hospitals"], [{"name": "Fixture General"}])

    def test_outage_on_empty_database_saves_nothing(self):
        tool, store = self._tool(None)
        tool.get_city_context("Fixture City", force_refresh=True, city_key="fixture")
        store.upsert_city_context.assert_not_called()

    def test_geocoding_outage_returns_stored_context_without_saving(self):
        stored = Mock(context={"hospitals": [{"name": "Fixture General"}], "pharmacies": []})
        tool, store = self._tool(stored)
        tool.geocode_location.return_value = None
        ctx = tool.get_city_context("Fixture City", force_refresh=True, city_key="fixture")
        store.upsert_city_context.assert_not_called()
        self.assertEqual(ctx["hospitals"], [{"name": "Fixture General"}])

    def test_emergency_only_snapshot_is_a_cache_miss(self):
        stored = Mock(context={"emergency_numbers": {}, "emergency_contacts": {}, "resolved_location": {}})
        tool, store = self._tool(stored)
        store.is_city_context_fresh.return_value = True
        self.assertIsNone(tool._load_city_cache("Fixture City", "fixture"))

    def test_successful_lookup_is_saved(self):
        tool, store = self._tool(None)
        tool.find_hospitals.return_value = [{"name": "Fixture General", "lat": 43.65, "lon": 15.95}]
        tool.get_city_context("Fixture City", force_refresh=True, city_key="fixture")
        store.upsert_city_context.assert_called_once()


class EmergencyUpsertTests(TestCase):
    def test_existing_fetched_at_is_kept(self):
        import pathlib
        import sys
        from datetime import datetime, timezone

        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "scripts"))
        from sync_supabase import _upsert_emergency_numbers_into_city_context

        old = datetime(2026, 1, 1, tzinfo=timezone.utc)
        store = Mock()
        store.get_city_context.return_value = Mock(context={"hospitals": []}, fetched_at=old)
        store.upsert_city_context.return_value = True
        _upsert_emergency_numbers_into_city_context("fixture", {"country_code": "HR"}, store, force=True)
        self.assertEqual(store.upsert_city_context.call_args[0][0].fetched_at, old)


class CoverageCheckTests(TestCase):
    def test_hospital_mentions_are_geocoded_into_the_list(self):
        tool = CityContextTool(datastore=Mock())
        self.addCleanup(tool._session.close)
        tool._ddg_search_with_timeout = Mock(return_value=[
            {"title": "Best hospitals", "body": "Fixture General Hospital leads the list."},
        ])
        tool._rate_limit_nominatim = Mock()
        tool._is_hospital_or_urgent_care_result = Mock(return_value=True)
        resp = Mock()
        resp.raise_for_status.return_value = None
        resp.json.return_value = [{"lat": "43.65", "lon": "15.95", "display_name": "Fixture"}]
        tool._session.get = Mock(return_value=resp)
        with patch("city_context.time.sleep"):
            out = tool._ddg_coverage_check([], "Fixture City", [15.9, 43.6, 16.0, 43.7])
        self.assertEqual([f["name"] for f in out], ["Fixture General Hospital"])

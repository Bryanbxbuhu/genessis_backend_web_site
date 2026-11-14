from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from storage.supabase_store import SupabaseStore


class StorageTests(TestCase):
    def test_partner_lookup_uses_supported_query_filters(self):
        store = object.__new__(SupabaseStore)
        store.client = Mock()
        query = Mock()
        query.eq.return_value = query
        query.execute.return_value = SimpleNamespace(data=[{"url": "https://partner.example"}])
        store.client.table.return_value.select.return_value = query
        self.assertEqual(store.get_partner_link("fixture", "US"), "https://partner.example")
        self.assertEqual(query.eq.call_args_list, [
            (("partner_key", "fixture"),), (("country_code", "US"),), (("enabled", True),),
        ])

    def test_missing_supabase_credentials_fail_at_client_creation(self):
        with patch.dict("os.environ", {"SUPABASE_URL": "", "SUPABASE_SERVICE_ROLE_KEY": ""}), \
                self.assertRaisesRegex(RuntimeError, "Missing Supabase credentials"):
            SupabaseStore()


class StaleFeedItemPurgeTests(TestCase):
    def _store(self, batches):
        store = object.__new__(SupabaseStore)
        store.client = Mock()
        self.query = Mock()
        for method in ("select", "is_", "lt", "in_", "limit", "delete"):
            getattr(self.query, method).return_value = self.query
        self.query.not_ = self.query
        self.query.execute.side_effect = [SimpleNamespace(data=rows) for rows in batches]
        store.client.table.return_value = self.query
        return store

    def test_deletes_unlinked_stale_items_in_batches(self):
        # Each select is followed by the delete of the ids it returned.
        store = self._store([[{"id": "a"}, {"id": "b"}], [], [{"id": "c"}], [], []])
        self.assertEqual(store.purge_stale_feed_items(), 3)
        self.query.is_.assert_called_with("feed_item_cities", "null")
        deleted_ids = [call.args[1] for call in self.query.in_.call_args_list if call.args[0] == "id"]
        self.assertEqual(deleted_ids, [["a", "b"], ["c"]])

    def test_advisory_sources_are_exempt(self):
        store = self._store([[]])
        store.purge_stale_feed_items()
        exempt = [call.args[1] for call in self.query.in_.call_args_list if call.args[0] == "source_key"]
        self.assertEqual(exempt, [["us_travel_advisories", "canada_travel_advisories"]])

    def test_work_is_capped_per_run(self):
        store = self._store([[{"id": "a"}, {"id": "b"}], []])
        self.assertEqual(store.purge_stale_feed_items(max_rows=2, batch_size=2), 2)
        self.assertEqual(self.query.delete.call_count, 1)

    def test_database_error_stops_without_raising(self):
        store = self._store([])
        self.query.execute.side_effect = RuntimeError("statement timeout")
        self.assertEqual(store.purge_stale_feed_items(), 0)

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


class EgressTests(TestCase):
    """Reads and writes that used to send whole tables back over the network."""

    def _store(self, rows):
        store = object.__new__(SupabaseStore)
        store.client = Mock()
        self.query = Mock()
        for method in ("select", "eq", "order", "in_", "limit", "delete", "update", "insert", "upsert",
                       "neq", "gte", "lt", "is_"):
            getattr(self.query, method).return_value = self.query
        self.query.not_ = self.query
        self.query.execute.return_value = SimpleNamespace(data=rows)
        store.client.table.return_value = self.query
        return store

    ADVISORY = [{"id": "1", "source_key": "us_travel_advisories", "title": "Croatia", "raw": {}}]

    def test_full_table_source_read_is_served_from_memory(self):
        store = self._store(self.ADVISORY)
        first = store.get_feed_items(source_key="us_travel_advisories")
        second = store.get_feed_items(source_key="us_travel_advisories")
        self.assertEqual([i.title for i in first], [i.title for i in second])
        self.assertEqual(self.query.execute.call_count, 1)

    def test_city_or_time_scoped_reads_are_not_cached(self):
        store = self._store(self.ADVISORY)
        store.get_feed_items(source_key="local10_miami", since_hours=48)
        store.get_feed_items(source_key="local10_miami", since_hours=48)
        self.assertEqual(self.query.execute.call_count, 4)  # two queries per call

    def test_writing_a_source_invalidates_its_cached_read(self):
        store = self._store(self.ADVISORY)
        store._feed_item_optional_columns = None
        store.get_feed_items(source_key="us_travel_advisories")
        store.upsert_feed_item(
            source_key="us_travel_advisories", guid="g", url=None, title="t", summary="s", published_at=None
        )
        calls = self.query.execute.call_count
        store.get_feed_items(source_key="us_travel_advisories")
        self.assertEqual(self.query.execute.call_count, calls + 1)

    def test_purge_delete_returns_no_rows(self):
        from storage.supabase_store import MINIMAL

        store = self._store([])
        self.query.execute.side_effect = [SimpleNamespace(data=[{"id": "a"}]), SimpleNamespace(data=[]), SimpleNamespace(data=[])]
        store.purge_stale_feed_items()
        self.query.delete.assert_called_with(returning=MINIMAL)

    def test_new_feed_item_insert_returns_only_its_id(self):
        store = self._store([])
        store._feed_item_optional_columns = None
        self.query.execute.side_effect = [SimpleNamespace(data=[]), SimpleNamespace(data=[{"id": "new"}])]
        new_id = store.upsert_feed_item(
            source_key="s", guid="g", url=None, title="t", summary="", published_at=None
        )
        self.assertEqual(new_id, "new")
        self.query.select.assert_called_with("id")

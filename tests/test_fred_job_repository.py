"""FRED 원본 기록의 Item 구분과 체크포인트 트랜잭션을 검사한다."""
from unittest.mock import MagicMock

from repositories import fred_job_repository as repo
from tests.fred_job_fixtures import OfflineFREDTest, make_item


class FREDJobRepositoryTest(OfflineFREDTest):
    def setUp(self):
        super().setUp()
        self.item = make_item()
        self.connection = MagicMock()
        self.connection.__enter__.return_value = self.connection
        self.connection.__exit__.return_value = False
        self.cursor = self.connection.cursor.return_value.__enter__.return_value
        self.source = dict(provider="FRED", data_type="MACRO_OBSERVATION", external_id="range",
                           pipeline_job_item_id=2, storage_backend="LOCAL", storage_key="raw.json.gz",
                           object_uri="file:///raw.json.gz", object_size=100, content_hash="a"*64,
                           dedupe_key="b"*64, collected_at="2026-12-15T00:00:00+00:00")

    def test_binding_preserves_content_and_separates_items(self):
        first = repo.bind_source_to_item(self.source, self.item)
        repeated = repo.bind_source_to_item(self.source, self.item)
        second = repo.bind_source_to_item({**self.source, "pipeline_job_item_id": 3}, make_item(item_id=3))
        self.assertEqual(first["dedupe_key"], repeated["dedupe_key"])
        self.assertNotEqual(first["dedupe_key"], second["dedupe_key"])
        self.assertEqual(self.source["content_hash"], first["content_hash"])
        self.assertEqual("b"*64, self.source["dedupe_key"])

    def test_wrong_item_and_source_rejected(self):
        for source in ({**self.source, "pipeline_job_item_id": None}, {**self.source, "provider": "BLS"}):
            with self.subTest(source=source), self.assertRaises(repo.FREDJobStateError):
                repo.bind_source_to_item(source, self.item)

    def test_load_ends_read_transaction(self):
        self.cursor.fetchone.return_value = ({"stage": "RAW_REGISTERED"},)
        self.assertEqual("RAW_REGISTERED", repo.load_checkpoint(self.connection, self.item)["stage"])
        self.assertEqual((2, 1), self.cursor.execute.call_args.args[1])
        self.assertIsNone(self.connection.__exit__.call_args.args[0])

    def test_load_requires_running_item(self):
        self.cursor.fetchone.return_value = None
        with self.assertRaises(repo.FREDJobStateError):
            repo.load_checkpoint(self.connection, self.item)

    def test_raw_and_checkpoint_share_transaction(self):
        self.cursor.fetchone.side_effect = [(501,), (2,)]
        checkpoint = repo.register_raw(self.connection, self.item, [self.source], {"contract": "fred-raw-v1"})
        self.assertEqual("RAW_REGISTERED", checkpoint["stage"])
        self.assertEqual(501, checkpoint["raw_sources"][0]["id"])
        self.assertEqual(1, self.connection.__enter__.call_count)
        self.assertIn("UPDATE pipeline_job_item", self.cursor.execute.call_args.args[0])
        self.assertEqual((2, 1), self.cursor.execute.call_args.args[1][1:])

    def test_checkpoint_update_failure_does_not_return_success(self):
        self.cursor.fetchone.side_effect = [(501,), None]
        with self.assertRaises(repo.FREDJobStateError):
            repo.register_raw(self.connection, self.item, [self.source], {})
        self.assertIs(repo.FREDJobStateError, self.connection.__exit__.call_args.args[0])

    def test_finish_guards_status_and_refreshes_parent(self):
        self.cursor.fetchone.side_effect = [(1,), ("SUCCESS",)]
        self.assertEqual("SUCCESS", repo.finish_item(self.connection, self.item, "COLLECTED", {}))
        self.assertIn("status = 'RUNNING'", self.cursor.execute.call_args_list[0].args[0])
        self.assertIn("UPDATE pipeline_job", self.cursor.execute.call_args_list[1].args[0])

    def test_finish_does_not_overwrite_changed_item(self):
        self.cursor.fetchone.return_value = None
        with self.assertRaises(repo.FREDJobStateError):
            repo.finish_item(self.connection, self.item, "COLLECTED", {})
        self.assertEqual(1, self.cursor.execute.call_count)

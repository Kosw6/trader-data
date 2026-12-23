"""FRED SQL 적재기의 숫자 전달, 판본과 원본 연결 계약을 검사한다."""
import copy
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock

from repositories.fred_observation_repository import load_fred_records
from tests.fred_job_fixtures import OfflineFREDTest, SPEC
from tests.test_fred_transformer import make_payload
from transformers.macro.fred_transformer import transform_fred


class FREDObservationRepositoryTest(OfflineFREDTest):
    def setUp(self):
        super().setUp()
        self.source = {"id": 501, "job_id": 1, "object_uri": "file:///fixture.json.gz",
                       "collected_at": datetime(2026, 12, 16, tzinfo=timezone.utc)}
        self.connection = MagicMock()
        self.cursor = self.connection.cursor.return_value.__enter__.return_value

    def records(self, rows=None):
        return transform_fred(make_payload(rows), SPEC, self.source["collected_at"], self.source["object_uri"])

    def test_numeric_value_is_decimal_and_two_lineage_rows(self):
        self.cursor.fetchone.side_effect = [None, (10,), (20,)]
        records = self.records([("2025-01-02", "0.32")])
        result = load_fred_records(self.connection, SPEC, records, self.source)
        calls = self.cursor.execute.call_args_list
        self.assertEqual(Decimal("0.32"), calls[1].args[1][2])
        self.assertIsInstance(calls[1].args[1][2], Decimal)
        self.assertEqual({"observations": 1, "statuses": 0, "vintages": 1, "lineage": 2}, result)
        self.assertEqual(2, sum("INSERT INTO public.record_lineage" in call.args[0] for call in calls))

    def test_loader_does_not_commit_or_mutate_records(self):
        self.cursor.fetchone.side_effect = [None, (10,), (20,)]
        records = self.records([("2025-01-02", "0.32")])
        original = copy.deepcopy(records)
        load_fred_records(self.connection, SPEC, records, self.source)
        self.assertEqual(original, records)
        self.connection.commit.assert_not_called()
        self.connection.rollback.assert_not_called()

    def test_vintage_uses_collection_time_without_claiming_original_release(self):
        self.cursor.fetchone.side_effect = [None, (10,), (20,)]
        load_fred_records(self.connection, SPEC, self.records([("2025-01-02", "1")]), self.source)
        query, params = next(call.args for call in self.cursor.execute.call_args_list if "INSERT INTO public.macro_observation_vintage" in call.args[0])
        self.assertIn("COLLECTED_FALLBACK", query)
        self.assertIn("FALSE", query)
        self.assertEqual(self.source["collected_at"], params[2])
        self.assertIn("LEAST", query)

    def test_delayed_raw_preserves_newer_current_value(self):
        self.cursor.fetchone.side_effect = [(10, "a" * 64, datetime(2026, 12, 17, tzinfo=timezone.utc)), None, (20,)]
        result = load_fred_records(self.connection, SPEC, self.records([("2025-01-02", "1")]), self.source)
        self.assertEqual(1, result["vintages"])
        query = self.cursor.execute.call_args_list[1].args[0]
        self.assertIn("EXCLUDED.collected_at >= macro_observation.collected_at", query)

    def test_same_timestamp_conflicting_values_are_rejected(self):
        self.cursor.fetchone.return_value = (10, "a" * 64, self.source["collected_at"])
        with self.assertRaisesRegex(ValueError, "SAME_COLLECTION_TIME_CONFLICT"):
            load_fred_records(self.connection, SPEC, self.records([("2025-01-02", "1")]), self.source)
        self.assertEqual(1, self.cursor.execute.call_count)

    def test_missing_value_is_status_without_zero_or_delete(self):
        self.cursor.fetchone.return_value = (30,)
        result = load_fred_records(self.connection, SPEC, self.records([("2025-01-02", ".")]), self.source)
        self.assertEqual({"observations": 0, "statuses": 1, "vintages": 0, "lineage": 1}, result)
        sql = " ".join(call.args[0] for call in self.cursor.execute.call_args_list)
        self.assertNotIn("DELETE", sql)
        self.assertNotIn("INSERT INTO public.macro_observation (", sql)

    def test_older_status_gets_existing_id_for_lineage(self):
        self.cursor.fetchone.side_effect = [None, (30,)]
        result = load_fred_records(self.connection, SPEC, self.records([("2025-01-02", ".")]), self.source)
        self.assertEqual(1, result["lineage"])
        self.assertIn("SELECT id FROM public.macro_observation_status", self.cursor.execute.call_args_list[1].args[0])

    def test_empty_result_does_not_write_or_delete(self):
        result = load_fred_records(self.connection, SPEC, self.records([]), self.source)
        self.assertEqual(0, sum(result.values()))
        self.cursor.execute.assert_not_called()


if __name__ == "__main__":
    import unittest
    unittest.main()

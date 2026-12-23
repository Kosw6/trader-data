"""FRED 원본 대사, 검증 실패, 완료 원장 보강과 offset 순서를 검사한다."""
import tempfile
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from collectors.common import LocalPipelineStorage, content_hash
from jobs.fred import fred_macro_etl_worker as worker
from tests.fred_job_fixtures import OfflineFREDTest, SPEC, make_bundle, make_item


class FREDETLWorkerTest(OfflineFREDTest):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        bundle = make_bundle()
        bundle.pop("observations")
        self.source = LocalPipelineStorage(Path(self.temp.name)).write_raw_json(
            provider="FRED", data_type="MACRO_OBSERVATION", external_id="T10Y2Y-2025-01-02-2025-01-03", payload=bundle,
            collected_at=datetime(2026, 12, 16, tzinfo=timezone.utc))
        self.source.update(id=501, pipeline_job_item_id=2, job_id=1, job_source="FRED",
                           job_type="FRED_MACRO_BACKFILL", item_key="FRED:T10Y2Y",
                           parameters=make_item().parameters, processing_status="COLLECTED",
                           collected_at=datetime(2026, 12, 16, tzinfo=timezone.utc))
        self.connection = MagicMock()
        self.args = SimpleNamespace(consumer_name="fred-test", max_records=0)
        self.patches = {}
        for target, options in (("load_source_object", {"return_value": self.source}),
                                ("find_series", {"return_value": asdict(SPEC)}),
                                ("load_fred_records", {"return_value": {"observations": 1, "statuses": 1}}),
                                ("mark_source_object_status", {}), ("record_processed_event", {})):
            replacement = patch.object(worker, target, **options)
            self.patches[target] = replacement.start()
            self.addCleanup(replacement.stop)
        self.event = {"eventType": "RAW_OBJECT_READY", "eventVersion": 1, "collectionContract": "fred-raw-v1",
                      "source": "FRED", "jobSource": "FRED", "jobType": self.source["job_type"],
                      "jobId": 1, "itemId": 2, "itemKey": "FRED:T10Y2Y", "sourceObjectId": 501,
                      "idempotencyKey": "RAW_OBJECT_READY:FRED:2:501", "dataType": "MACRO_OBSERVATION",
                      "externalId": self.source["external_id"], "storageBackend": self.source["storage_backend"],
                      "storageKey": self.source["storage_key"], "objectUri": self.source["object_uri"],
                      "objectSize": self.source["object_size"], "contentHash": self.source["content_hash"],
                      "parameters": self.source["parameters"]}
        self.message = SimpleNamespace(value=self.event, topic="trader.raw.fred.ready", partition=0, offset=3)

    def test_gzip_raw_is_transformed_and_loaded(self):
        result = worker.process_source_object(self.connection, 501, self.args, event=self.event)
        self.assertEqual(1, result["stats"]["observations"])
        records = self.patches["load_fred_records"].call_args.args[2]
        self.assertEqual("0.32", records["macro_observation"][0]["value"])
        self.assertEqual("PROVIDER_UNAVAILABLE", records["macro_observation_status"][0]["status"])
        self.assertEqual(["PROCESSING", "PROCESSED"], [call.args[2] for call in self.patches["mark_source_object_status"].call_args_list])

    def test_event_fields_must_match_database_even_when_already_processed(self):
        self.source["processing_status"] = "PROCESSED"
        for field, value in (("source", "BLS"), ("itemId", 9), ("jobId", 9),
                             ("contentHash", "a" * 64), ("eventVersion", True),
                             ("parameters", {}), ("objectUri", "file:///another")):
            with self.subTest(field=field):
                event = {**self.event, field: value}
                with self.assertRaisesRegex(ValueError, "EVENT_SOURCE_MISMATCH"):
                    worker.process_source_object(self.connection, 501, event=event)
        self.patches["mark_source_object_status"].assert_not_called()

    def test_completed_source_can_repair_ledger_without_reading_raw(self):
        self.source["processing_status"] = "PROCESSED"
        with patch.object(worker, "read_raw_payload", side_effect=AssertionError("원본을 다시 읽지 않는다")):
            result = worker.process_kafka_message(self.connection, self.message, self.args)
        self.assertEqual("already_processed", result["result"])
        self.patches["record_processed_event"].assert_called_once()
        self.patches["load_fred_records"].assert_not_called()

    def test_hash_tamper_is_failed_without_loading(self):
        self.source["content_hash"] = "a" * 64
        with self.assertRaisesRegex(ValueError, "RAW_HASH_CHANGED"):
            worker.process_source_object(self.connection, 501)
        self.patches["load_fred_records"].assert_not_called()
        self.assertEqual("FAILED", self.patches["mark_source_object_status"].call_args.args[2])

    def test_size_tamper_is_failed_without_loading(self):
        self.source["object_size"] += 1
        with self.assertRaisesRegex(ValueError, "RAW_SIZE_CHANGED"):
            worker.process_source_object(self.connection, 501)
        self.patches["load_fred_records"].assert_not_called()

    def test_scope_tamper_is_rejected(self):
        self.source["external_id"] = "T10Y3M-2025-01-02-2025-01-03"
        with self.assertRaisesRegex(ValueError, "SOURCE_SCOPE_CHANGED"):
            worker.process_source_object(self.connection, 501)
        self.patches["mark_source_object_status"].assert_not_called()

    def test_wrong_provider_is_not_marked_failed(self):
        self.source["provider"] = "BLS"
        with self.assertRaisesRegex(ValueError, "SOURCE_INVALID"):
            worker.process_source_object(self.connection, 501)
        self.patches["mark_source_object_status"].assert_not_called()

    def test_non_object_raw_is_rejected_without_loading(self):
        self.source["content_hash"] = content_hash([])
        with patch.object(worker, "read_raw_payload", return_value=[]):
            with self.assertRaisesRegex(ValueError, "PAYLOAD_INVALID"):
                worker.process_source_object(self.connection, 501)
        self.patches["load_fred_records"].assert_not_called()

    def test_standalone_raw_must_also_match_its_external_identity(self):
        self.source["pipeline_job_item_id"] = None
        self.source["external_id"] = "different-raw"
        with self.assertRaisesRegex(ValueError, "RAW_SCOPE_CHANGED"):
            worker.process_source_object(self.connection, 501)
        self.patches["load_fred_records"].assert_not_called()

    def test_loader_exception_leaves_no_success_or_consumer_receipt(self):
        self.patches["load_fred_records"].side_effect = ValueError("fixture failure")
        with self.assertRaisesRegex(ValueError, "fixture failure"):
            worker.process_kafka_message(self.connection, self.message, self.args)
        self.patches["record_processed_event"].assert_not_called()
        self.assertNotIn("PROCESSED", [call.args[2] for call in self.patches["mark_source_object_status"].call_args_list])
        self.assertTrue(any(call.args[0] is ValueError for call in self.connection.__exit__.call_args_list))

    def test_unknown_commit_is_not_recorded_as_failure(self):
        import psycopg2
        self.patches["load_fred_records"].side_effect = psycopg2.OperationalError("unknown commit")
        with self.assertRaises(psycopg2.OperationalError):
            worker.process_kafka_message(self.connection, self.message, self.args)
        self.assertNotIn("FAILED", [call.args[2] for call in self.patches["mark_source_object_status"].call_args_list])
        self.patches["record_processed_event"].assert_not_called()

    def test_bad_event_types_are_rejected_before_database(self):
        for event in (None, [], {}, {"sourceObjectId": True}, {"sourceObjectId": 0}):
            with self.subTest(event=event), self.assertRaises(ValueError):
                worker.process_kafka_message(self.connection, SimpleNamespace(value=event), self.args)
        self.patches["load_source_object"].assert_not_called()

    def test_ledger_failure_propagates(self):
        self.patches["record_processed_event"].side_effect = RuntimeError("ledger unavailable")
        with self.assertRaisesRegex(RuntimeError, "ledger unavailable"):
            worker.process_kafka_message(self.connection, self.message, self.args)

    def test_consumer_commits_only_current_partition_after_success(self):
        consumer, heartbeat = MagicMock(), MagicMock()
        consumer.__iter__.return_value = iter([self.message])
        with patch.object(worker, "process_kafka_message") as process:
            worker.consume(self.connection, consumer, self.args, heartbeat)
        process.assert_called_once()
        positions = consumer.commit.call_args.args[0]
        self.assertEqual(1, len(positions))
        self.assertEqual(4, next(iter(positions.values())).offset)
        self.assertEqual("trader.raw.fred.ready", next(iter(positions)).topic)

    def test_consumer_does_not_commit_after_failure(self):
        consumer, heartbeat = MagicMock(), MagicMock()
        consumer.__iter__.return_value = iter([self.message])
        with patch.object(worker, "process_kafka_message", side_effect=RuntimeError("fixture")):
            with self.assertRaisesRegex(RuntimeError, "fixture"):
                worker.consume(self.connection, consumer, self.args, heartbeat)
        consumer.commit.assert_not_called()


if __name__ == "__main__":
    import unittest
    unittest.main()

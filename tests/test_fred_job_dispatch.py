"""FRED의 Kafka 분배와 예상하지 못한 오류의 체크포인트 보존을 검사한다."""
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from jobs.dispatcher import dispatch_item
from messaging.kafka import kafka_pipeline_consumer as consumer
from tests.fred_job_fixtures import OfflineFREDTest, make_item


class FREDDispatchTest(OfflineFREDTest):
    def test_dispatches_to_item_handler_with_server_configuration(self):
        with patch("jobs.fred.fred_macro_collector.process_item", return_value="SUCCESS") as process:
            self.assertEqual("SUCCESS", dispatch_item(MagicMock(), make_item()))
        args = process.call_args.args[2]
        self.assertEqual("pipeline_output/fred", args.output_dir)

    def test_combined_and_missing_mode_are_rejected(self):
        with patch("jobs.fred.fred_macro_collector.process_item") as process:
            for params in ({}, {"pipelineMode": "COMBINED"}):
                with self.subTest(params=params), self.assertRaises(ValueError):
                    dispatch_item(MagicMock(), make_item(parameters=params))
        process.assert_not_called()

    def test_existing_bls_dispatch_is_unchanged(self):
        item = make_item(source="BLS", job_type="BLS_MACRO_BACKFILL", item_key="BLS:X")
        with patch("jobs.bls.bls_macro_collector.process_item", return_value="SUCCESS") as process:
            self.assertEqual("SUCCESS", dispatch_item(MagicMock(), item))
        process.assert_called_once()


class FREDConsumerTest(OfflineFREDTest):
    def setUp(self):
        super().setUp()
        self.connection = MagicMock()
        self.message = SimpleNamespace(value={"idempotencyKey": "JOB_ITEM_QUEUED:2", "itemId": 2,
                                               "source": "FRED", "jobType": "FRED_MACRO_BACKFILL"},
                                       topic="fixture", partition=0, offset=1)
        self.replacements = {}
        for name, options in (
            ("find_processed_event", {"return_value": None}),
            ("claim_queued_item_by_id", {"return_value": make_item()}),
            ("dispatch_item", {"return_value": "SUCCESS"}),
            ("current_event_status", {"return_value": ("SUCCESS", None)}),
            ("record_processed_event", {}), ("fail_claimed_item", {}),
        ):
            replacement = patch.object(consumer, name, **options)
            self.replacements[name] = replacement.start()
            self.addCleanup(replacement.stop)

    def test_success_is_recorded(self):
        self.assertEqual("success", consumer.process_message(self.connection, self.message, "fixture"))
        self.replacements["record_processed_event"].assert_called_once()

    def test_expected_failed_item_is_recorded_as_failed(self):
        self.replacements["current_event_status"].return_value = ("FAILED", "FRED_COLLECTION_FAILED")
        self.assertEqual("failed", consumer.process_message(self.connection, self.message, "fixture"))
        self.replacements["fail_claimed_item"].assert_not_called()

    def test_unknown_exception_is_not_recorded_or_overwritten(self):
        self.replacements["dispatch_item"].side_effect = RuntimeError("checkpoint conflict")
        with self.assertRaises(RuntimeError):
            consumer.process_message(self.connection, self.message, "fixture")
        self.replacements["record_processed_event"].assert_not_called()
        self.replacements["fail_claimed_item"].assert_not_called()

    def test_duplicate_event_does_not_run_again(self):
        self.replacements["find_processed_event"].return_value = {"status": "SUCCESS"}
        self.assertEqual("duplicate", consumer.process_message(self.connection, self.message, "fixture"))
        self.replacements["dispatch_item"].assert_not_called()

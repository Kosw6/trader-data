"""FRED process_item의 수집·인계·재시도와 실행 상태 보존을 검사한다."""
import copy
import os
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import requests

from collectors.fred.fred_client import FREDClient, FREDClientError
from jobs.fred import fred_macro_collector as worker
from jobs.fred.job_contract import CONTRACT
from repositories import fred_job_repository as repo
from tests.fred_job_fixtures import OfflineFREDTest, SPEC, make_bundle, make_item, make_receipt


class FREDJobCollectorTest(OfflineFREDTest):
    def setUp(self):
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.item = make_item()
        self.args = SimpleNamespace(output_dir=self.temp.name, controller_url="http://controller.test", admin_api_key="fake-admin")
        self.connection = MagicMock()
        self.client = MagicMock(spec=FREDClient)
        self.client.get_observations.return_value = make_bundle()
        self.patches = {}
        for target, options in (
            ("get_series_spec", {"return_value": SPEC}),
            ("FREDClient", {"return_value": self.client}),
            ("report_raw_ready", {"return_value": make_receipt(self.item)}),
        ):
            replacement = patch.object(worker, target, **options)
            self.patches[target] = replacement.start()
            self.addCleanup(replacement.stop)
        for target, options in (
            ("load_checkpoint", {"return_value": {}}),
            ("register_raw", {"side_effect": self.register_raw}),
            ("finish_item", {"side_effect": lambda c, i, status, cp, **kw: "SUCCESS" if status == "COLLECTED" else "FAILED"}),
        ):
            replacement = patch.object(repo, target, **options)
            self.patches[target] = replacement.start()
            self.addCleanup(replacement.stop)

    def register_raw(self, connection, item, sources, checkpoint):
        source = {**repo.bind_source_to_item(sources[0], item), "id": 501}
        return {**checkpoint, "stage": "RAW_REGISTERED", "raw_sources": [source]}

    def process(self):
        return worker.process_item(self.connection, self.item, self.args)

    def checkpoint(self):
        return copy.deepcopy(self.patches["finish_item"].call_args.args[3])

    def test_collects_with_item_storage_then_reports_and_completes(self):
        self.assertEqual("SUCCESS", self.process())
        checkpoint = self.checkpoint()
        self.assertEqual("RAW_READY", checkpoint["stage"])
        source = checkpoint["raw_sources"][0]
        self.assertEqual(self.item.item_id, source["pipeline_job_item_id"])
        self.assertIn("job-1/item-2", source["object_uri"])
        self.assertEqual(1, len(list(Path(self.temp.name).rglob("*.json.gz"))))
        self.client.close.assert_called_once()
        self.patches["report_raw_ready"].assert_called_once_with("http://controller.test", "fake-admin", 501)
        self.assertEqual("COLLECTED", self.patches["finish_item"].call_args.args[2])
        self.assertNotIn("fake-test-key", str(checkpoint))

    def test_report_timeout_preserves_checkpoint_and_retry_does_not_fetch(self):
        self.patches["report_raw_ready"].side_effect = requests.Timeout("test")
        self.assertEqual("FAILED", self.process())
        checkpoint = self.checkpoint()
        self.assertEqual("RAW_REGISTERED", checkpoint["stage"])
        self.assertEqual("FRED_RAW_READY_UNCONFIRMED", self.patches["finish_item"].call_args.kwargs["error_code"])
        self.patches["load_checkpoint"].return_value = checkpoint
        self.patches["report_raw_ready"].side_effect = None
        self.assertEqual("SUCCESS", self.process())
        self.assertEqual(1, self.patches["FREDClient"].call_count)
        self.assertEqual(1, self.client.get_observations.call_count)
        self.assertEqual(1, self.patches["register_raw"].call_count)

    def test_wrong_receipt_cannot_mark_collected(self):
        self.patches["report_raw_ready"].return_value = make_receipt(make_item(item_id=99))
        self.assertEqual("FAILED", self.process())
        self.assertEqual("RAW_REGISTERED", self.checkpoint()["stage"])

    def test_blank_topic_setting_uses_shared_default(self):
        with patch.dict(os.environ, {"KAFKA_RAW_FRED_TOPIC": "  "}):
            self.assertEqual("SUCCESS", self.process())

    def test_changed_contract_stops_before_http(self):
        self.patches["load_checkpoint"].return_value = {"contract": CONTRACT, "contract_hash": "wrong"}
        with self.assertRaises(repo.FREDJobStateError):
            self.process()
        self.patches["FREDClient"].assert_not_called()
        self.patches["finish_item"].assert_not_called()

    def test_invalid_changed_request_does_not_replace_existing_checkpoint(self):
        self.patches["load_checkpoint"].return_value = {"contract": CONTRACT, "stage": "RAW_REGISTERED"}
        self.item.parameters["startDate"] = "invalid"
        with self.assertRaises(repo.FREDJobStateError):
            self.process()
        self.patches["finish_item"].assert_not_called()

    def test_modified_checkpoint_raw_never_refetches(self):
        self.process()
        checkpoint = self.checkpoint()
        checkpoint["raw_sources"][0]["content_hash"] = "0"*64
        self.patches["load_checkpoint"].return_value = checkpoint
        self.patches["report_raw_ready"].reset_mock()
        with self.assertRaises(repo.FREDJobStateError):
            self.process()
        self.assertEqual(1, self.client.get_observations.call_count)
        self.patches["report_raw_ready"].assert_not_called()

    def test_changed_file_size_stops_handoff(self):
        self.process()
        checkpoint = self.checkpoint()
        checkpoint["raw_sources"][0]["object_size"] += 1
        self.patches["load_checkpoint"].return_value = checkpoint
        with self.assertRaises(repo.FREDJobStateError):
            self.process()

    def test_invalid_parameters_are_recorded_without_collection(self):
        self.item.parameters["startDate"] = "2025-99-99"
        self.assertEqual("FAILED", self.process())
        self.patches["FREDClient"].assert_not_called()
        self.assertEqual("INVALID_REQUEST", self.checkpoint()["stage"])

    def test_missing_series_is_recorded_without_http(self):
        self.patches["get_series_spec"].side_effect = LookupError("missing")
        self.assertEqual("FAILED", self.process())
        self.assertEqual("FRED_SERIES_NOT_REGISTERED", self.patches["finish_item"].call_args.kwargs["error_code"])
        self.patches["FREDClient"].assert_not_called()

    def test_missing_api_key_is_recorded(self):
        with patch.dict(os.environ, {"FRED_API_KEY": ""}):
            self.assertEqual("FAILED", self.process())
        self.patches["FREDClient"].assert_not_called()

    def test_provider_failure_closes_client_without_handoff(self):
        self.client.get_observations.side_effect = FREDClientError("provider rejected")
        self.assertEqual("FAILED", self.process())
        self.client.close.assert_called_once()
        self.patches["register_raw"].assert_not_called()
        self.patches["report_raw_ready"].assert_not_called()

    def test_unknown_failure_is_held_and_client_closed(self):
        self.client.get_observations.side_effect = OSError("unknown storage state")
        with self.assertRaises(OSError):
            self.process()
        self.client.close.assert_called_once()
        self.patches["finish_item"].assert_not_called()

    def test_changed_item_during_registration_is_not_completed(self):
        self.patches["register_raw"].side_effect = repo.FREDJobStateError("cancelled")
        with self.assertRaises(repo.FREDJobStateError):
            self.process()
        self.patches["report_raw_ready"].assert_not_called()
        self.patches["finish_item"].assert_not_called()

    def test_ready_checkpoint_can_retry_without_api_credentials(self):
        self.process()
        self.patches["load_checkpoint"].return_value = self.checkpoint()
        with patch.dict(os.environ, {"FRED_API_KEY": ""}):
            self.assertEqual("SUCCESS", self.process())
        self.assertEqual(1, self.patches["FREDClient"].call_count)

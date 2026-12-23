"""명시적인 로컬 PostgreSQL의 임시 스키마에서 FRED 적재와 복구를 검증한다.

FRED_ETL_TEST_DATABASE_URL이 없으면 실행하지 않는다. 외부 FRED와 Kafka는
호출하지 않으며 실제 원본 gzip, SQL, 커밋, 롤백, 원장 보강을 확인한다.
"""
import os
import re
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn, parse_dsn
from psycopg2.extras import Json

from collectors.common import LocalPipelineStorage
from jobs.fred import fred_macro_etl_worker as worker
from repositories.fred_job_repository import bind_source_to_item
from repositories.raw_repository import load_source_object, upsert_collected_source_object
from tests.test_fred_transformer import make_payload


@unittest.skipUnless(os.getenv("FRED_ETL_TEST_DATABASE_URL"), "로컬 FRED_ETL_TEST_DATABASE_URL을 명시해야 합니다.")
class FREDETLDatabaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        original_dsn = os.environ["FRED_ETL_TEST_DATABASE_URL"]
        if parse_dsn(original_dsn).get("host") not in {"localhost", "127.0.0.1", "::1"}:
            raise ValueError("명시적인 로컬 DB만 허용합니다.")
        cls.dsn = make_dsn(original_dsn, host="127.0.0.1", hostaddr="127.0.0.1", connect_timeout="3",
                           options="-c statement_timeout=5000 -c lock_timeout=1000")
        cls.schema = "fred_etl_test_" + uuid4().hex
        schema_env = patch.dict(os.environ, {"TRADER_DATA_DATA_SCHEMA": cls.schema, "TRADER_DATA_CONTROL_SCHEMA": cls.schema})
        schema_env.start()
        cls.addClassCleanup(schema_env.stop)
        root = Path(__file__).resolve().parents[2] / "trader-controller/db/migration"
        base = (root / "V001__create_trader_data_schema.sql").read_text(encoding="utf-8-sig")
        connection = psycopg2.connect(cls.dsn)
        try:
            with connection, connection.cursor() as cursor:
                cursor.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema)))
                cursor.execute("SELECT set_config('search_path',%s,false)", (cls.schema,))
                for table in ("macro_series", "macro_release", "macro_observation", "macro_observation_vintage",
                              "collection_schedule", "pipeline_job", "pipeline_job_item", "source_object", "record_lineage"):
                    definition = re.search(r"CREATE TABLE " + table + r"\s*\([\s\S]*?\n\);", base)
                    if definition is None:
                        raise RuntimeError("테이블 정의 누락: " + table)
                    cursor.execute(definition.group())
                for migration in ("V006__add_macro_observation_status.sql", "V012__add_source_object_storage_key.sql", "V014__add_source_object_processing_audit.sql"):
                    cursor.execute((root / migration).read_text(encoding="utf-8-sig"))
                ledger = (root / "V007__add_kafka_outbox_tracking.sql").read_text(encoding="utf-8-sig")
                cursor.execute(re.search(r"CREATE TABLE IF NOT EXISTS processed_event\s*\([\s\S]*?\n\);", ledger).group())
        finally:
            connection.close()
        cls.addClassCleanup(cls.drop_schema)

    @classmethod
    def drop_schema(cls):
        if not re.fullmatch(r"fred_etl_test_[a-f0-9]{32}", cls.schema):
            raise RuntimeError("테스트 스키마 이름이 아닙니다.")
        connection = psycopg2.connect(cls.dsn)
        try:
            with connection, connection.cursor() as cursor:
                cursor.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema)))
        finally:
            connection.close()

    def setUp(self):
        self.connection = psycopg2.connect(self.dsn)
        self.addCleanup(self.connection.close)
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("SELECT set_config('search_path',%s,false)", (self.schema,))
            cursor.execute("SELECT current_schema()")
            self.assertEqual(self.schema, cursor.fetchone()[0])
            cursor.execute("TRUNCATE macro_series,macro_release,collection_schedule,pipeline_job,source_object,processed_event RESTART IDENTITY CASCADE")
            cursor.execute("INSERT INTO macro_series (provider,external_series_id,name,category,frequency,unit,country_code) "
                           "VALUES ('FRED','T10Y2Y','금리차','SPREAD','DAILY','Percent','US')")
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.env = patch.dict(os.environ, {"RAW_STORAGE_BACKEND": "LOCAL", "RAW_STORAGE_COMPRESSION": "gzip", "RAW_STORAGE_BASE_URI": ""})
        self.env.start()
        self.addCleanup(self.env.stop)
        blocker = patch("requests.sessions.Session.request", side_effect=AssertionError("실제 외부 호출 금지"))
        blocker.start()
        self.addCleanup(blocker.stop)
        self.stamp = datetime(2026, 12, 16, 9, tzinfo=timezone.utc)

    def source(self, rows=None, *, stamp=None):
        payload = make_payload(rows)
        parameters = {"pipelineMode": "COLLECT_ONLY", "startDate": payload["observation_start"], "endDate": payload["observation_end"]}
        stamp = stamp or self.stamp
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("INSERT INTO pipeline_job (job_type,source,status,requested_by,idempotency_key,parameters) "
                           "VALUES ('FRED_MACRO_BACKFILL','FRED','SUCCESS','TEST',%s,%s) RETURNING id", (uuid4().hex, Json(parameters)))
            job_id = cursor.fetchone()[0]
            cursor.execute("INSERT INTO pipeline_job_item (job_id,item_key,status) VALUES (%s,'FRED:T10Y2Y','COLLECTED') RETURNING id", (job_id,))
            item_id = cursor.fetchone()[0]
            storage = LocalPipelineStorage(Path(self.temp.name), pipeline_job_item_id=item_id)
            raw = storage.write_raw_json("FRED", "MACRO_OBSERVATION", "T10Y2Y-2025-01-01-2025-01-31", payload, stamp)
            raw = bind_source_to_item(raw, SimpleNamespace(item_id=item_id))
            source_id = upsert_collected_source_object(cursor, raw)
        return load_source_object(self.connection, source_id)

    def count(self, table):
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table)))
            return cursor.fetchone()[0]

    def event(self, source):
        return {"eventType": "RAW_OBJECT_READY", "eventVersion": 1, "collectionContract": "fred-raw-v1",
                "source": "FRED", "jobSource": "FRED", "jobType": source["job_type"], "jobId": source["job_id"],
                "itemId": source["pipeline_job_item_id"], "itemKey": source["item_key"], "sourceObjectId": source["id"],
                "idempotencyKey": f"RAW_OBJECT_READY:FRED:{source['pipeline_job_item_id']}:{source['id']}",
                "dataType": source["data_type"], "externalId": source["external_id"], "storageBackend": source["storage_backend"],
                "storageKey": source["storage_key"], "objectUri": source["object_uri"], "objectSize": source["object_size"],
                "contentHash": source["content_hash"], "parameters": source["parameters"]}

    def test_normal_status_vintage_lineage_and_checkpoint(self):
        source = self.source()
        result = worker.process_source_object(self.connection, source["id"])
        self.assertEqual({"observations": 2, "statuses": 2, "vintages": 2, "lineage": 6}, result["stats"])
        self.assertEqual(2, self.count("macro_observation"))
        self.assertEqual(2, self.count("macro_observation_status"))
        self.assertEqual(6, self.count("record_lineage"))
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("SELECT value,available_at,availability_source,is_initial FROM macro_observation_vintage ORDER BY id")
            row = cursor.fetchone()
            self.assertEqual((Decimal("0.32"), self.stamp, "COLLECTED_FALLBACK", False), row)
            cursor.execute("SELECT checkpoint->'etl'->>'source_object_id' FROM pipeline_job_item WHERE id=%s", (source["pipeline_job_item_id"],))
            self.assertEqual(str(source["id"]), cursor.fetchone()[0])

    def test_same_raw_replay_does_not_duplicate(self):
        source = self.source()
        worker.process_source_object(self.connection, source["id"])
        before = [self.count(table) for table in ("macro_observation", "macro_observation_vintage", "record_lineage")]
        with patch.object(worker, "read_raw_payload", side_effect=AssertionError("재조회 금지")):
            self.assertEqual("already_processed", worker.process_source_object(self.connection, source["id"])["result"])
        self.assertEqual(before, [self.count(table) for table in ("macro_observation", "macro_observation_vintage", "record_lineage")])

    def test_revisions_and_reverted_values_preserve_all_snapshots(self):
        for offset, value in enumerate(("0.32", "0.40", "0.32")):
            source = self.source([("2025-01-02", value)], stamp=self.stamp + timedelta(days=offset))
            worker.process_source_object(self.connection, source["id"])
        self.assertEqual(1, self.count("macro_observation"))
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("SELECT value,available_at FROM macro_observation_vintage ORDER BY available_at")
            self.assertEqual([(Decimal(value), self.stamp + timedelta(days=index)) for index, value in enumerate(("0.32", "0.40", "0.32"))], cursor.fetchall())
            cursor.execute("SELECT value FROM macro_observation")
            self.assertEqual(Decimal("0.32"), cursor.fetchone()[0])

    def test_old_raw_does_not_replace_new_value(self):
        for offset, value in ((1, "0.4"), (0, "0.3")):
            source = self.source([("2025-01-02", value)], stamp=self.stamp + timedelta(days=offset))
            worker.process_source_object(self.connection, source["id"])
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("SELECT value,collected_at FROM macro_observation")
            self.assertEqual((Decimal("0.4"), self.stamp + timedelta(days=1)), cursor.fetchone())
        self.assertEqual(2, self.count("macro_observation_vintage"))

    def test_recollection_preserves_earlier_snapshot_time(self):
        for offset in (0, 1):
            source = self.source([("2025-01-02", "0.32")], stamp=self.stamp + timedelta(days=offset))
            worker.process_source_object(self.connection, source["id"])
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("SELECT min(available_at),max(available_at) FROM macro_observation_vintage")
            self.assertEqual((self.stamp, self.stamp + timedelta(days=1)), cursor.fetchone())

    def test_missing_does_not_delete_previous_numeric_value(self):
        for offset, value in enumerate(("0.32", ".")):
            source = self.source([("2025-01-02", value)], stamp=self.stamp + timedelta(days=offset))
            worker.process_source_object(self.connection, source["id"])
        with self.connection, self.connection.cursor() as cursor:
            cursor.execute("SELECT value FROM macro_observation")
            self.assertEqual(Decimal("0.32"), cursor.fetchone()[0])
        self.assertEqual(1, self.count("macro_observation_status"))

    def test_same_timestamp_conflict_rolls_back_and_marks_failure(self):
        first = self.source([("2025-01-02", "0.32")])
        worker.process_source_object(self.connection, first["id"])
        second = self.source([("2025-01-02", "0.4")])
        with self.assertRaisesRegex(ValueError, "SAME_COLLECTION_TIME_CONFLICT"):
            worker.process_source_object(self.connection, second["id"])
        self.assertEqual(1, self.count("macro_observation_vintage"))
        self.assertEqual("FAILED", load_source_object(self.connection, second["id"])["processing_status"])

    def test_lineage_failure_rolls_back_values_and_allows_retry(self):
        source = self.source([("2025-01-02", "0.32")])
        with patch("repositories.fred_observation_repository.write_lineage", side_effect=ValueError("fixture lineage failure")):
            with self.assertRaisesRegex(ValueError, "fixture lineage failure"):
                worker.process_source_object(self.connection, source["id"])
        self.assertEqual(0, self.count("macro_observation"))
        self.assertEqual(0, self.count("macro_observation_vintage"))
        self.assertEqual(0, self.count("record_lineage"))
        self.assertEqual("FAILED", load_source_object(self.connection, source["id"])["processing_status"])
        worker.process_source_object(self.connection, source["id"])
        self.assertEqual(1, self.count("macro_observation"))

    def test_committed_etl_can_repair_missing_consumer_ledger(self):
        source = self.source([("2025-01-02", "0.32")])
        message = SimpleNamespace(value=self.event(source), topic="trader.raw.fred.ready", partition=0, offset=7)
        args = SimpleNamespace(consumer_name="fred-etl-db-test")
        with patch.object(worker, "record_processed_event", side_effect=RuntimeError("interrupted after commit")):
            with self.assertRaisesRegex(RuntimeError, "interrupted after commit"):
                worker.process_kafka_message(self.connection, message, args)
        self.assertEqual(0, self.count("processed_event"))
        result = worker.process_kafka_message(self.connection, message, args)
        self.assertEqual("already_processed", result["result"])
        self.assertEqual(1, self.count("processed_event"))
        self.assertEqual(1, self.count("macro_observation_vintage"))

    def test_empty_result_can_be_completed_and_replayed(self):
        source = self.source([])
        self.assertEqual(0, sum(worker.process_source_object(self.connection, source["id"])["stats"].values()))
        self.assertEqual("already_processed", worker.process_source_object(self.connection, source["id"])["result"])

    def test_forged_event_does_not_change_other_source(self):
        source = self.source()
        event = self.event(source)
        event["contentHash"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "EVENT_SOURCE_MISMATCH"):
            worker.process_source_object(self.connection, source["id"], event=event)
        self.assertEqual("COLLECTED", load_source_object(self.connection, source["id"])["processing_status"])
        self.assertEqual(0, self.count("macro_observation"))


if __name__ == "__main__":
    unittest.main()

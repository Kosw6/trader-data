"""Go의 로컬 통합 테스트에서만 실행하는 FRED Job 연결 검증기다.

실제 Go HTTP, PostgreSQL, Python Consumer를 사용하고 FRED 응답만 대체한다.
외부 FRED, AWS, Kafka 브로커에는 연결하지 않는다. 테스트 전용 스키마만 사용한다.
"""

import copy
import json
import os
import re
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit
from unittest.mock import patch

import psycopg2
import requests
from psycopg2.extensions import make_dsn, parse_dsn

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from jobs.fred import fred_macro_collector as worker
from jobs.fred import fred_macro_etl_worker as etl
from messaging.kafka.kafka_pipeline_consumer import process_message
from tests.fred_job_fixtures import make_bundle


def main():
    schema = os.environ["FRED_PIPELINE_TEST_SCHEMA"]
    if not re.fullmatch(r"fred_pipeline_test_[a-f0-9]{16}", schema):
        raise RuntimeError("검증 전용 스키마가 아닙니다.")
    raw_dsn = os.environ["FRED_PIPELINE_TEST_DSN"]
    if parse_dsn(raw_dsn).get("host") not in {"localhost", "127.0.0.1", "::1"}:
        raise RuntimeError("로컬 DB만 허용합니다.")
    url = os.environ["FRED_PIPELINE_CONTROLLER_URL"]
    if urlsplit(url).hostname != "127.0.0.1":
        raise RuntimeError("로컬 컨트롤러만 허용합니다.")
    dsn = make_dsn(raw_dsn, host="127.0.0.1", hostaddr="127.0.0.1", connect_timeout="3",
                   options=f"-c search_path={schema} -c statement_timeout=5000")
    os.environ["TRADER_DATA_DATA_SCHEMA"] = schema
    os.environ["TRADER_DATA_CONTROL_SCHEMA"] = schema
    connection = psycopg2.connect(dsn)
    request = requests.sessions.Session.request
    allowed_netloc = urlsplit(url).netloc
    fetches = []

    def local_request(session, method, url, **kwargs):
        if urlsplit(url).netloc != allowed_netloc:
            raise AssertionError("외부 HTTP 요청이 차단됐습니다.")
        return request(session, method, url, **kwargs)

    def api(path, body=None, *, expected=200):
        response = requests.post(url + path, json=body,
                                 headers={"X-Admin-API-Key": os.environ["FRED_PIPELINE_ADMIN_KEY"]}, timeout=5)
        assert response.status_code == expected, (response.status_code, response.text)
        return response.json()

    def rows(statement, parameters=()):
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(statement, parameters)
                return cursor.fetchall()

    def create(keys, suffix):
        return api("/api/v1/admin/pipeline/jobs", {
            "jobType": "FRED_MACRO_BACKFILL", "source": "FRED", "itemKeys": keys,
            "idempotencyKey": "local-fred-" + suffix,
            "parameters": {"pipelineMode": "COLLECT_ONLY", "startDate": "2025-01-02",
                           "endDate": "2025-01-03", "pageSize": 2, "maxPages": 3},
        }, expected=201)

    def consume_item(item_id):
        payload, topic, offset = rows("SELECT payload,topic,id FROM pipeline_outbox WHERE job_item_id=%s "
                                     "AND event_type='JOB_ITEM_QUEUED' ORDER BY id DESC LIMIT 1", (item_id,))[0]
        message = SimpleNamespace(value=payload, topic=topic, partition=0, offset=offset)
        return process_message(connection, message, "local-fred-probe")

    class FixtureClient:
        def __init__(self, key):
            pass

        def get_observations(self, series_id, start, end, **kwargs):
            fetches.append(series_id)
            bundle = copy.deepcopy(make_bundle())
            bundle["series_id"] = series_id
            return bundle

        def close(self):
            pass

    try:
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, {
            "FRED_API_KEY": "fake-fred-key", "FRED_OUTPUT_ROOT": root, "RAW_STORAGE_BACKEND": "LOCAL",
            "RAW_STORAGE_BASE_URI": "", "RAW_STORAGE_COMPRESSION": "gzip", "KAFKA_RAW_FRED_TOPIC": "trader.raw.fred.ready",
            "TRADER_CONTROLLER_URL": url, "ADMIN_API_KEY": os.environ["FRED_PIPELINE_ADMIN_KEY"],
            "NO_PROXY": "127.0.0.1,localhost", "HTTP_PROXY": "", "HTTPS_PROXY": "",
        }), patch("requests.sessions.Session.request", new=local_request), patch.object(worker, "FREDClient", FixtureClient):
            first = create(["FRED:T10Y2Y", "FRED:T10Y3M"], "first")
            for item in first["items"]:
                assert consume_item(item["id"]) == "success"
            assert consume_item(first["items"][0]["id"]) == "duplicate"
            assert len(fetches) == 2
            assert rows("SELECT status FROM pipeline_job WHERE id=%s", (first["job"]["id"],)) == [("SUCCESS",)]
            assert rows("SELECT count(*) FROM pipeline_outbox WHERE event_type='RAW_OBJECT_READY'") == [(2,)]

            second = create(["FRED:T10Y2Y"], "second")
            assert consume_item(second["items"][0]["id"]) == "success"
            assert rows("SELECT count(DISTINCT pipeline_job_item_id),count(*) FROM source_object WHERE external_id=%s",
                        ("T10Y2Y-2025-01-02-2025-01-03",)) == [(2, 2)]
            assert rows("SELECT count(DISTINCT content_hash) FROM source_object WHERE external_id=%s",
                        ("T10Y2Y-2025-01-02-2025-01-03",)) == [(1,)]

            third = create(["FRED:T10Y2Y"], "lost-response")
            item_id = third["items"][0]["id"]
            real_report = worker.report_raw_ready

            def lose_response(*args, **kwargs):
                real_report(*args, **kwargs)
                raise requests.Timeout("simulated lost response")

            with patch.object(worker, "report_raw_ready", side_effect=lose_response):
                assert consume_item(item_id) == "failed"
            checkpoint = rows("SELECT checkpoint FROM pipeline_job_item WHERE id=%s", (item_id,))[0][0]
            assert checkpoint["stage"] == "RAW_REGISTERED"
            count_before = len(fetches)
            outbox_before = rows("SELECT count(*) FROM pipeline_outbox WHERE event_type='RAW_OBJECT_READY'")[0][0]
            api(f"/api/v1/admin/pipeline/items/{item_id}/retry")
            api(f"/api/v1/admin/pipeline/items/{item_id}/retry", expected=409)
            assert consume_item(item_id) == "success"
            assert len(fetches) == count_before
            assert rows("SELECT count(*) FROM pipeline_outbox WHERE event_type='RAW_OBJECT_READY'") == [(outbox_before,)]
            assert rows("SELECT status FROM pipeline_job WHERE id=%s", (third["job"]["id"],)) == [("SUCCESS",)]
            assert rows("SELECT count(*) FROM processed_event WHERE idempotency_key LIKE %s", (f"JOB_ITEM_QUEUED:{item_id}:retry:%",)) == [(1,)]

            # 없는 시리즈는 Job 자체를 생성하지 못해야 한다.
            before = rows("SELECT count(*) FROM pipeline_job")[0][0]
            api("/api/v1/admin/pipeline/jobs", {
                "jobType": "FRED_MACRO_BACKFILL", "source": "FRED", "itemKeys": ["FRED:NOT_REGISTERED"],
                "parameters": {"pipelineMode": "COLLECT_ONLY", "startDate": "2025-01-02", "endDate": "2025-01-03"},
            }, expected=400)
            assert rows("SELECT count(*) FROM pipeline_job") == [(before,)]
            # 실제 Go가 만든 RAW_OBJECT_READY를 새 ETL 처리기로 전달한다.
            raw_events = rows("SELECT payload,topic,id FROM pipeline_outbox WHERE event_type='RAW_OBJECT_READY' ORDER BY id")
            etl_args = SimpleNamespace(consumer_name="local-fred-etl-probe")
            for payload, topic, offset in raw_events:
                etl.process_kafka_message(connection, SimpleNamespace(value=payload, topic=topic, partition=0, offset=offset), etl_args)
            assert rows("SELECT count(*) FROM macro_observation") == [(2,)]
            assert rows("SELECT count(*) FROM macro_observation_status") == [(2,)]
            assert rows("SELECT count(*) FROM macro_observation_vintage") == [(4,)]
            assert rows("SELECT count(*) FROM record_lineage") == [(12,)]
            assert rows("SELECT count(*) FROM source_object WHERE processing_status='PROCESSED'") == [(4,)]
            payload, topic, offset = raw_events[0]
            assert etl.process_kafka_message(connection, SimpleNamespace(value=payload, topic=topic, partition=0, offset=offset), etl_args)["result"] == "already_processed"
            assert rows("SELECT count(*) FROM record_lineage") == [(12,)]
            print(json.dumps({"success": True, "jobs": 3, "items": 4,
                              "mock_fred_fetches": len(fetches), "raw_ready_events": outbox_before,
                              "duplicate_skipped": True, "cross_job_source_preserved": True,
                              "lost_response_retry_without_refetch": True,
                              "actual_etl_loaded_sources": 4, "etl_lineage_rows": 12, "etl_replay_without_duplicate": True,
                              "kafka_broker_used": False, "external_fred_or_aws_used": False}))
    finally:
        connection.close()


if __name__ == "__main__":
    main()

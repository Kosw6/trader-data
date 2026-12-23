"""FRED Job 테스트가 공유하는 모의 입력과 외부 연결 차단 도구다."""

import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from collectors.fred.series_catalog import SeriesSpec


SPEC = SeriesSpec(101, "FRED", "T10Y2Y", "10년-2년 금리차", "SPREAD", "DAILY", "Percent", "NSA", "US")


def make_item(**changes):
    values = dict(item_id=2, job_id=1, item_key="FRED:T10Y2Y", source="FRED",
                  job_type="FRED_MACRO_BACKFILL", attempt_count=1,
                  priority=0, claimed_at=datetime.now(timezone.utc), parameters={
                      "pipelineMode": "COLLECT_ONLY", "startDate": "2025-01-02",
                      "endDate": "2025-01-03", "pageSize": 2, "maxPages": 3,
                  })
    values.update(changes)
    return SimpleNamespace(**values)


def make_bundle():
    rows = [{"date": "2025-01-02", "value": "0.32"}, {"date": "2025-01-03", "value": "."}]
    return dict(series_id="T10Y2Y", observation_start="2025-01-02", observation_end="2025-01-03",
                count=2, page_count=1, observations=list(rows),
                pages=[dict(offset=0, count=2, observations=rows)])


def make_receipt(item, source_id=501):
    return {"id": 701, "eventType": "RAW_OBJECT_READY", "topic": "trader.raw.fred.ready",
            "sourceObjectId": source_id, "jobItemId": item.item_id, "payload": {
                "source": "FRED", "jobId": item.job_id, "itemId": item.item_id,
                "sourceObjectId": source_id,
            }}


class OfflineFREDTest(unittest.TestCase):
    def setUp(self):
        super().setUp()
        env = patch.dict(os.environ, {"FRED_API_KEY": "fake-test-key", "RAW_STORAGE_BACKEND": "LOCAL",
                                      "RAW_STORAGE_BASE_URI": "", "RAW_STORAGE_COMPRESSION": "gzip",
                                      "KAFKA_RAW_FRED_TOPIC": "trader.raw.fred.ready"})
        env.start()
        self.addCleanup(env.stop)
        for target in ("requests.sessions.Session.request", "socket.create_connection",
                       "psycopg2.connect", "storage.s3.publish"):
            blocker = patch(target, side_effect=AssertionError("외부 연결은 테스트에서 차단됩니다."))
            blocker.start()
            self.addCleanup(blocker.stop)

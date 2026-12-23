"""명시적으로 지정한 로컬 PostgreSQL에서 FRED 카탈로그를 검증한다.

FRED_CATALOG_TEST_DATABASE_URL이 없으면 건너뛴다. 기존 테이블 대신
매번 새 테스트 스키마를 만들고 종료 시 해당 스키마만 제거한다.
FRED HTTP 응답은 모의 객체로 대체하고 실제 SQL, 커밋, 롤백, 잠금을 검사한다.
"""

import os
import re
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch
from uuid import uuid4

import psycopg2
from psycopg2 import sql
from psycopg2.errors import LockNotAvailable
from psycopg2.extensions import (
    TRANSACTION_STATUS_IDLE,
    make_dsn,
    parse_dsn,
)
from psycopg2.extras import RealDictCursor

from collectors.fred import series_catalog as catalog
from collectors.fred.fred_client import FREDClient, FREDClientError
from repositories import macro_series_repository as repo
from repositories.db import connect_database


@unittest.skipUnless(
    os.getenv("FRED_CATALOG_TEST_DATABASE_URL"),
    "FRED_CATALOG_TEST_DATABASE_URL로 로컬 DB 통합 테스트를 명시해야 합니다.",
)
class FREDSeriesCatalogDatabaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        """로컬 주소만 허용하고 실제 마이그레이션의 테이블 정의를 적용한다."""
        super().setUpClass()
        source_dsn = os.environ["FRED_CATALOG_TEST_DATABASE_URL"]
        config = parse_dsn(source_dsn)
        if config.get("host") not in {"localhost", "127.0.0.1", "::1"}:
            raise ValueError("이 통합 테스트는 명시적인 로컬 DB 주소만 허용합니다.")

        # DSN에 별도 hostaddr가 있더라도 실제 연결 대상은 IPv4 루프백으로 고정한다.
        cls.dsn = make_dsn(
            source_dsn,
            host="127.0.0.1",
            hostaddr="127.0.0.1",
            connect_timeout="3",
            application_name="fred_catalog_integration_test",
            options="-c statement_timeout=5000 -c lock_timeout=1000",
        )
        cls.schema = "fred_catalog_test_" + uuid4().hex
        schema_env = patch.dict(os.environ, {"TRADER_DATA_DATA_SCHEMA": cls.schema, "TRADER_DATA_CONTROL_SCHEMA": cls.schema})
        schema_env.start()
        cls.addClassCleanup(schema_env.stop)

        http_blocker = patch(
            "requests.sessions.Session.request",
            side_effect=AssertionError("DB 통합 테스트에서는 FRED API를 호출하지 않습니다."),
        )
        http_blocker.start()
        cls.addClassCleanup(http_blocker.stop)

        migration_root = (
            Path(__file__).resolve().parents[2]
            / "trader-controller" / "db" / "migration"
        )
        original = (migration_root / "V001__create_trader_data_schema.sql").read_text(
            encoding="utf-8-sig"
        )
        status_ddl = (migration_root / "V006__add_macro_observation_status.sql").read_text(
            encoding="utf-8-sig"
        )

        connection = cls.open_connection()
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(cls.schema))
                    )
                    cursor.execute("SELECT set_config('search_path', %s, false)", (cls.schema,))
                    for table in (
                        "macro_series", "macro_release", "macro_observation",
                        "macro_observation_vintage",
                    ):
                        match = re.search(
                            r"CREATE TABLE " + re.escape(table) + r"\s*\([\s\S]*?\n\);",
                            original,
                        )
                        if match is None:
                            raise RuntimeError("마이그레이션의 테이블 정의를 확인하지 못했습니다.")
                        cursor.execute(match.group(0))
                    cursor.execute(status_ddl)
        finally:
            connection.close()

        # 위 DDL은 하나의 트랜잭션이다. 성공한 경우에만 정리 작업을 등록한다.
        cls.addClassCleanup(cls.drop_test_schema)

    @classmethod
    def open_connection(cls, *, test_schema=False):
        """기존 DB 연결 함수를 사용하며 환경 파일의 접속 정보는 읽지 않는다."""
        with patch.dict(os.environ, {"DATABASE_URL": cls.dsn}), patch(
            "repositories.db.load_dotenv", return_value=False
        ):
            connection = connect_database()
        if test_schema:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute("SELECT set_config('search_path', %s, false)", (cls.schema,))
        return connection

    @classmethod
    def drop_test_schema(cls):
        """이 테스트가 만든 임의 이름의 스키마만 삭제한다."""
        if not re.fullmatch(r"fred_catalog_test_[a-f0-9]{32}", cls.schema):
            raise RuntimeError("테스트용 스키마 이름 검증에 실패했습니다.")
        connection = cls.open_connection()
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(cls.schema))
                    )
        finally:
            connection.close()

    def setUp(self):
        """각 테스트 전에 전용 테이블을 비우고 가짜 FRED 응답을 준비한다."""
        self.connection = self.open_connection(test_schema=True)
        self.addCleanup(self.connection.close)
        with self.connection:
            with self.connection.cursor() as cursor:
                cursor.execute("SELECT current_schema()")
                self.assertEqual(self.schema, cursor.fetchone()[0])
                cursor.execute(
                    sql.SQL("TRUNCATE TABLE {}.macro_series RESTART IDENTITY CASCADE").format(
                        sql.Identifier(self.schema)
                    )
                )

        self.client = MagicMock(spec=FREDClient)
        self.client.get_series_metadata.side_effect = lambda series_id: {
            "id": series_id,
            "title": "Treasury yield spread " + series_id,
            "frequency_short": "D",
            "units": "Percent",
            "seasonal_adjustment_short": "NSA",
        }

    def create(self, series_id="T10Y2Y", **options):
        """공통 등록 조건에 테스트별 변경값을 덮어써 생성 함수를 호출한다."""
        arguments = {"category": "INTEREST_RATE_SPREAD", "country_code": "US"}
        arguments.update(options)
        return catalog.create_series(self.connection, self.client, series_id, **arguments)

    def query_one(self, statement, parameters=()):
        """테스트 전용 연결에서 SQL을 실행하고 첫 행을 반환한다."""
        with self.connection:
            with self.connection.cursor() as cursor:
                cursor.execute(statement, parameters)
                return cursor.fetchone()

    def add_observation(self, series_id, *, connection=None):
        """삭제 보호 검사용으로 테스트 전용 관측값 한 건을 등록한다."""
        target = self.connection if connection is None else connection
        with target:
            with target.cursor() as cursor:
                cursor.execute(
                    """INSERT INTO macro_observation
                        (series_id, reference_period, value, period_code, content_hash, collected_at)
                        VALUES (%s, '2025-01-02', 0.32, 'D', %s, %s) RETURNING id""",
                    (series_id, "a" * 64, datetime.now(timezone.utc)),
                )
                return cursor.fetchone()[0]

    def test_create_two_series_is_committed_for_another_connection(self):
        """두 지표를 실제로 등록하고 다른 연결에서도 조회되는지 확인한다."""
        first = self.create("T10Y2Y")
        second = self.create("T10Y3M")
        self.assertNotEqual(first.id, second.id)

        other = self.open_connection(test_schema=True)
        try:
            stored = catalog.get_series_spec(other, "T10Y3M")
            self.assertEqual(second, stored)
        finally:
            other.close()
        self.assertEqual((2,), self.query_one("SELECT count(*) FROM macro_series"))

    def test_get_normalizes_id_and_returns_spec(self):
        """정리된 시리즈 ID로 조회하고 실제 행을 SeriesSpec으로 변환한다."""
        created = self.create()
        found = catalog.get_series_spec(self.connection, " t10y2y ")
        self.assertIsInstance(found, catalog.SeriesSpec)
        self.assertEqual(created, found)

    def test_update_preserves_technical_metadata(self):
        """표시 이름·분류 수정 후 단위·주기·제공자 정보가 유지되는지 확인한다."""
        before = self.create()
        updated = catalog.update_series(
            self.connection, "T10Y2Y", name="미국 10년-2년 금리차", category="SPREAD"
        )
        stored = catalog.get_series_spec(self.connection, "T10Y2Y")
        self.assertEqual(updated, stored)
        self.assertEqual("미국 10년-2년 금리차", stored.name)
        self.assertEqual("SPREAD", stored.category)
        for field in ("id", "provider", "frequency", "unit", "seasonal_adjustment", "country_code"):
            self.assertEqual(getattr(before, field), getattr(stored, field))

    def test_duplicate_rolls_back_and_connection_remains_usable(self):
        """실제 UNIQUE 위반 뒤 롤백되고 기존 행과 연결이 유지되는지 확인한다."""
        original = self.create()
        with self.assertRaisesRegex(ValueError, "이미 등록"):
            self.create()
        self.assertEqual(TRANSACTION_STATUS_IDLE, self.connection.get_transaction_status())
        self.assertEqual(original, catalog.get_series_spec(self.connection, "T10Y2Y"))
        self.assertEqual((1,), self.query_one("SELECT count(*) FROM macro_series"))

    def test_invalid_input_is_not_inserted(self):
        """국가 코드 검증 실패 시 DB에 새 지표가 생기지 않는지 확인한다."""
        with self.assertRaises(ValueError):
            self.create(country_code="USA")
        self.client.get_series_metadata.assert_not_called()
        self.assertEqual((0,), self.query_one("SELECT count(*) FROM macro_series"))

    def test_invalid_metadata_is_not_inserted(self):
        """다른 시리즈의 메타데이터를 받으면 DB에 등록하지 않는다."""
        self.client.get_series_metadata.side_effect = None
        self.client.get_series_metadata.return_value = {"id": "OTHER"}
        with self.assertRaises(ValueError):
            self.create()
        self.assertEqual((0,), self.query_one("SELECT count(*) FROM macro_series"))

    def test_provider_failure_is_not_inserted(self):
        """FRED 조회 실패가 있으면 실제 DB에도 행이 생기지 않는다."""
        self.client.get_series_metadata.side_effect = FREDClientError("test unavailable")
        with self.assertRaises(FREDClientError):
            self.create()
        self.assertEqual((0,), self.query_one("SELECT count(*) FROM macro_series"))

    def test_delete_unused_series_is_committed(self):
        """자료가 없는 지표는 실제로 삭제되고 재조회되지 않는다."""
        original = self.create()
        self.assertEqual(original, catalog.delete_series(self.connection, "T10Y2Y"))
        with self.assertRaises(LookupError):
            catalog.get_series_spec(self.connection, "T10Y2Y")
        self.assertEqual((0,), self.query_one("SELECT count(*) FROM macro_series"))

    def test_observation_and_vintage_survive_rejected_delete(self):
        """지표 삭제가 차단되면 관측값과 판본 이력도 그대로 남는다."""
        spec = self.create()
        observation_id = self.add_observation(spec.id)
        now = datetime.now(timezone.utc)
        self.query_one(
            """INSERT INTO macro_observation_vintage
                (observation_id, value, available_at, availability_source,
                 collected_at, content_hash, is_initial)
                VALUES (%s, 0.32, %s, 'COLLECTED_FALLBACK', %s, %s, true) RETURNING id""",
            (observation_id, now, now, "b" * 64),
        )
        with self.assertRaisesRegex(ValueError, "이력"):
            catalog.delete_series(self.connection, "T10Y2Y")
        self.assertEqual(TRANSACTION_STATUS_IDLE, self.connection.get_transaction_status())
        self.assertEqual(spec, catalog.get_series_spec(self.connection, "T10Y2Y"))
        self.assertEqual((Decimal("0.32"),), self.query_one("SELECT value FROM macro_observation"))
        self.assertEqual((1,), self.query_one("SELECT count(*) FROM macro_observation_vintage"))

    def test_status_history_alone_blocks_delete(self):
        """숫자 관측값 없이 상태 이력만 있어도 지표 삭제가 차단된다."""
        spec = self.create()
        self.query_one(
            """INSERT INTO macro_observation_status
                (series_id, reference_period, period_code, status, raw_value,
                 content_hash, collected_at)
                VALUES (%s, '2025-01-02', 'D', 'PROVIDER_UNAVAILABLE', '.', %s, %s)
                RETURNING id""",
            (spec.id, "c" * 64, datetime.now(timezone.utc)),
        )
        with self.assertRaisesRegex(ValueError, "이력"):
            catalog.delete_series(self.connection, "T10Y2Y")
        self.assertEqual((0,), self.query_one("SELECT count(*) FROM macro_observation"))
        self.assertEqual((1,), self.query_one("SELECT count(*) FROM macro_observation_status"))
        self.assertEqual(spec, catalog.get_series_spec(self.connection, "T10Y2Y"))

    def test_missing_series_does_not_report_success(self):
        """없는 지표의 조회·수정·삭제 모두 LookupError로 끝난다."""
        operations = (
            lambda: catalog.get_series_spec(self.connection, "T10Y2Y"),
            lambda: catalog.update_series(
                self.connection, "T10Y2Y", name="spread", category="SPREAD"
            ),
            lambda: catalog.delete_series(self.connection, "T10Y2Y"),
        )
        for index, operation in enumerate(operations):
            with self.subTest(operation=index):
                with self.assertRaises(LookupError):
                    operation()
                self.assertEqual(TRANSACTION_STATUS_IDLE, self.connection.get_transaction_status())

    def test_parent_lock_blocks_concurrent_observation_insert(self):
        """삭제 전 부모 행 잠금이 다른 연결의 관측값 FK 삽입을 대기시킨다."""
        spec = self.create()
        other = self.open_connection(test_schema=True)
        try:
            with self.connection:
                with self.connection.cursor(cursor_factory=RealDictCursor) as cursor:
                    locked = repo.find_series(cursor, "FRED", "T10Y2Y", lock=True)
                    self.assertEqual(spec.id, locked["id"])
                    with self.assertRaises(LockNotAvailable):
                        with other:
                            with other.cursor() as second:
                                second.execute("SET LOCAL lock_timeout = '250ms'")
                                second.execute(
                                    """INSERT INTO macro_observation
                                        (series_id, reference_period, value, period_code,
                                         content_hash, collected_at)
                                        VALUES (%s, '2025-01-02', 0.32, 'D', %s, %s)""",
                                    (spec.id, "d" * 64, datetime.now(timezone.utc)),
                                )
            # 부모 잠금이 풀린 뒤 같은 연결에서 다시 적재하면 성공해야 한다.
            self.add_observation(spec.id, connection=other)
            self.assertEqual((1,), self.query_one("SELECT count(*) FROM macro_observation"))
        finally:
            other.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)

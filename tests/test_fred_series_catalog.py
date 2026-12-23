"""FRED 메타데이터와 DB 기반 카탈로그를 외부 연결 없이 검사한다.

실제 클라이언트, 카탈로그, 저장소 함수를 실행하되 HTTP 응답과 DB
연결·커서는 가짜 객체로 대체한다. API 키와 DATABASE_URL은 필요 없다.
SQL 실행 결과와 잠금 효과 자체를 확인하는 PostgreSQL 통합 테스트는 아니다.
"""

import copy
import unittest
from unittest.mock import MagicMock, patch

from psycopg2.errors import UniqueViolation
from psycopg2.extras import RealDictCursor

from collectors.fred import series_catalog as catalog
from collectors.fred.fred_client import FREDClient, FREDClientError
from repositories import macro_series_repository as repo


METADATA = {
    "id": "T10Y2Y",
    "title": "10-Year minus 2-Year Treasury",
    "frequency_short": "D",
    "units": "Percent",
    "seasonal_adjustment_short": "NSA",
}

SERIES_RECORD = {
    "provider": "FRED",
    "external_series_id": "T10Y2Y",
    "name": METADATA["title"],
    "category": "INTEREST_RATE_SPREAD",
    "frequency": "DAILY",
    "unit": "Percent",
    "seasonal_adjustment": "NSA",
    "country_code": "US",
}

# INSERT ... RETURNING 또는 SELECT로 받은 DB 행을 대신한다.
SERIES_ROW = {"id": 101, **SERIES_RECORD}


def make_response(payload=None, *, status=200, headers=None):
    """지정한 JSON과 상태 코드를 반환하는 가짜 HTTP 응답을 만든다."""
    response = MagicMock()
    response.status_code = status
    response.headers = headers or {}
    response.json.return_value = payload

    # 실제 코드의 with session.get(...) as response를 지원한다.
    response.__enter__.return_value = response
    response.__exit__.return_value = False
    return response


class OfflineTestCase(unittest.TestCase):
    """모의 객체를 빠뜨려 실제 연결을 시도하면 즉시 실패하게 한다."""

    def setUp(self):
        super().setUp()
        for target in (
            "requests.sessions.Session.request",
            "socket.create_connection",
            "psycopg2.connect",
        ):
            blocker = patch(
                target,
                side_effect=AssertionError(
                    f"이 테스트에서는 외부 연결을 허용하지 않습니다: {target}"
                ),
            )
            blocker.start()
            # 성공·실패 여부와 무관하게 테스트마다 원래 함수로 복원한다.
            self.addCleanup(blocker.stop)


class FREDMetadataTest(OfflineTestCase):
    def setUp(self):
        """HTTP 세션과 재시도 대기를 가짜 객체로 바꾼다."""
        super().setUp()

        session_patch = patch("collectors.fred.fred_client.requests.Session")
        self.session = session_patch.start().return_value
        self.addCleanup(session_patch.stop)

        sleep_patch = patch("collectors.fred.fred_client.time.sleep")
        self.sleep = sleep_patch.start()
        self.addCleanup(sleep_patch.stop)

        self.client = FREDClient("fake-test-key")
        self.addCleanup(self.client.close)

    def test_metadata_endpoint_and_normalization(self):
        """ID를 정리하고 관측값 주소 대신 메타데이터 주소로 요청한다."""
        self.session.get.return_value = make_response({"seriess": [METADATA]})

        result = self.client.get_series_metadata(" t10y2y ")

        self.assertEqual(METADATA, result)
        self.session.get.assert_called_once()
        args, kwargs = self.session.get.call_args
        self.assertEqual(FREDClient.SERIES_URL, args[0])
        self.assertEqual(
            {
                "api_key": "fake-test-key",
                "file_type": "json",
                "series_id": "T10Y2Y",
            },
            kwargs["params"],
        )
        self.assertFalse(kwargs["allow_redirects"])
        self.assertEqual((5, 20), kwargs["timeout"])

    def test_metadata_wrong_root_rejected(self):
        """FRED의 배열 이름인 seriess가 없으면 잘못된 응답으로 처리한다."""
        self.session.get.return_value = make_response({"series": [METADATA]})

        with self.assertRaises(FREDClientError):
            self.client.get_series_metadata("T10Y2Y")

    def test_metadata_empty_multiple_or_wrong_identity_rejected(self):
        """응답이 비었거나 여러 건이거나 요청한 지표가 아니면 거절한다."""
        for rows in (
            [],
            [METADATA, METADATA],
            [dict(METADATA, id="T10Y3M")],
            [None],
        ):
            with self.subTest(rows=rows):
                self.session.get.return_value = make_response({"seriess": rows})
                with self.assertRaises(FREDClientError):
                    self.client.get_series_metadata("T10Y2Y")

    def test_metadata_retries_429_on_metadata_endpoint(self):
        """429 뒤에는 지정된 대기 시간을 적용하고 같은 주소로 재요청한다."""
        self.session.get.side_effect = [
            make_response(status=429, headers={"Retry-After": "2"}),
            make_response({"seriess": [METADATA]}),
        ]

        result = self.client.get_series_metadata("T10Y2Y")

        self.assertEqual(METADATA, result)
        self.sleep.assert_called_once_with(2)
        self.assertEqual(
            [FREDClient.SERIES_URL, FREDClient.SERIES_URL],
            [call.args[0] for call in self.session.get.call_args_list],
        )

    def test_metadata_400_not_retried(self):
        """잘못된 요청인 HTTP 400은 한 번만 요청하고 종료한다."""
        self.session.get.return_value = make_response(status=400)

        with self.assertRaisesRegex(FREDClientError, "HTTP 400"):
            self.client.get_series_metadata("T10Y2Y")

        self.assertEqual(1, self.session.get.call_count)
        self.sleep.assert_not_called()


class FREDSeriesCatalogTest(OfflineTestCase):
    def setUp(self):
        """가짜 연결·커서·FRED 응답을 준비하고 실제 저장소 함수는 유지한다."""
        super().setUp()
        self.connection = MagicMock()
        self.connection.__enter__.return_value = self.connection
        self.connection.__exit__.return_value = False

        # with connection.cursor(...) as cursor 안에서 사용할 객체다.
        self.cursor = self.connection.cursor.return_value.__enter__.return_value
        self.cursor.connection = self.connection

        self.client = MagicMock(spec=FREDClient)
        self.client.get_series_metadata.return_value = copy.deepcopy(METADATA)

    def create(self, **options):
        """공통 등록 조건에 테스트별 변경값을 덮어써 생성 함수를 실행한다."""
        values = {
            "category": "INTEREST_RATE_SPREAD",
            "country_code": "us",
        }
        values.update(options)
        return catalog.create_series(
            self.connection, self.client, " t10y2y ", **values
        )

    def test_get_uses_real_dict_cursor_and_bound_parameters(self):
        """조회 결과는 SeriesSpec으로 바꾸고 SQL과 입력값은 분리해 전달한다."""
        self.cursor.fetchone.return_value = SERIES_ROW

        spec = catalog.get_series_spec(self.connection, " t10y2y ")

        self.assertIsInstance(spec, catalog.SeriesSpec)
        self.assertEqual("T10Y2Y", spec.external_series_id)
        self.connection.cursor.assert_called_once_with(cursor_factory=RealDictCursor)
        sql, params = self.cursor.execute.call_args.args
        self.assertIn("WHERE provider = %s", sql)
        self.assertEqual(("FRED", "T10Y2Y"), params)
        self.assertIsNone(self.connection.__exit__.call_args.args[0])

    def test_get_missing_raises(self):
        """등록되지 않은 지표를 조회하면 LookupError를 전달한다."""
        self.cursor.fetchone.return_value = None

        with self.assertRaises(LookupError):
            catalog.get_series_spec(self.connection, "T10Y2Y")

    def test_create_validates_before_opening_transaction(self):
        """FRED 검증을 먼저 끝내고 트랜잭션에 진입해 INSERT를 전달한다."""
        events = []

        def metadata_for(series_id):
            events.append("http")
            self.assertEqual("T10Y2Y", series_id)
            return METADATA

        def enter_transaction():
            events.append("transaction")
            return self.connection

        self.client.get_series_metadata.side_effect = metadata_for
        self.connection.__enter__.side_effect = enter_transaction
        self.cursor.fetchone.return_value = SERIES_ROW

        spec = self.create()

        self.assertEqual(["http", "transaction"], events)
        self.assertEqual(101, spec.id)
        sql, record = self.cursor.execute.call_args.args
        self.assertIn("INSERT INTO public.macro_series", sql)
        self.assertEqual(SERIES_RECORD, record)
        self.assertNotIn("api_key", record)

    def test_create_duplicate_exits_transaction_with_original_error(self):
        """중복 예외를 트랜잭션 종료에 전달한 뒤 사용자용 오류로 바꾼다."""
        self.cursor.execute.side_effect = UniqueViolation("duplicate")

        with self.assertRaisesRegex(ValueError, "이미 등록"):
            self.create()

        # 실제 롤백은 psycopg2의 __exit__ 책임이다. 여기서는 전달만 확인한다.
        self.assertIs(UniqueViolation, self.connection.__exit__.call_args.args[0])

    def test_create_input_invalid_before_http_or_sql(self):
        """분류·국가 코드·표시 이름이 잘못되면 HTTP와 SQL을 실행하지 않는다."""
        for options in (
            {"category": ""},
            {"country_code": "USA"},
            {"country_code": "12"},
            {"country_code": "한글"},
            {"name": ""},
            {"name": "x" * 256},
        ):
            with self.subTest(options=options):
                with self.assertRaises(ValueError):
                    self.create(**options)

        self.client.get_series_metadata.assert_not_called()
        self.connection.__enter__.assert_not_called()
        self.connection.cursor.assert_not_called()

    def test_create_bad_metadata_does_not_start_sql(self):
        """지표 ID·주기·단위·계절조정 검증에 실패하면 저장하지 않는다."""
        for metadata in (
            None,
            dict(METADATA, id="OTHER"),
            dict(METADATA, frequency_short="X"),
            dict(METADATA, units=""),
            dict(METADATA, seasonal_adjustment_short=""),
        ):
            with self.subTest(metadata=metadata):
                self.client.get_series_metadata.return_value = metadata
                with self.assertRaises(ValueError):
                    self.create()

        self.connection.__enter__.assert_not_called()
        self.connection.cursor.assert_not_called()

    def test_create_http_failure_does_not_start_sql(self):
        """외부 메타데이터를 확인하지 못하면 DB 저장을 시도하지 않는다."""
        self.client.get_series_metadata.side_effect = FREDClientError("unavailable")

        with self.assertRaises(FREDClientError):
            self.create()

        self.connection.__enter__.assert_not_called()
        self.connection.cursor.assert_not_called()

    def test_metadata_frequency_conversion_and_nullable_seasonal(self):
        """각 FRED 주기를 내부 표현으로 바꾸고 계절조정 미지정도 허용한다."""
        expected_frequencies = {
            "D": "DAILY",
            "W": "WEEKLY",
            "BW": "BIWEEKLY",
            "M": "MONTHLY",
            "Q": "QUARTERLY",
            "SA": "SEMIANNUAL",
            "A": "ANNUAL",
        }
        for short, expected in expected_frequencies.items():
            with self.subTest(short=short):
                self.client.get_series_metadata.return_value = dict(
                    METADATA,
                    frequency_short=short,
                    seasonal_adjustment_short=None,
                )

                record = catalog.validate_series_for_create(
                    self.client, "T10Y2Y", category="SPREAD", country_code="US"
                )

                self.assertEqual(expected, record["frequency"])
                self.assertIsNone(record["seasonal_adjustment"])

    def test_update_changes_display_only_with_bound_parameters(self):
        """작은따옴표가 있는 이름도 SQL과 분리하고 기술 메타데이터는 유지한다."""
        self.cursor.fetchone.return_value = dict(
            SERIES_ROW, name="Investor's spread", category="SPREAD"
        )

        spec = catalog.update_series(
            self.connection, "t10y2y", name="Investor's spread", category="SPREAD"
        )

        self.assertEqual("Investor's spread", spec.name)
        sql, params = self.cursor.execute.call_args.args
        self.assertEqual(
            ("Investor's spread", "SPREAD", "FRED", "T10Y2Y"), params
        )
        self.assertNotIn("Investor's spread", sql)
        # SET 절에 표시용 두 필드 이외의 변경이 없는지 확인한다.
        assignments = sql.split("SET", 1)[1].split("WHERE", 1)[0]
        self.assertEqual(
            "name = %s, category = %s", " ".join(assignments.split())
        )

    def test_update_missing_raises(self):
        """수정할 지표가 없으면 성공으로 처리하지 않는다."""
        self.cursor.fetchone.return_value = None

        with self.assertRaises(LookupError):
            catalog.update_series(
                self.connection, "T10Y2Y", name="spread", category="SPREAD"
            )

    def test_delete_unused_checks_references_before_delete(self):
        """행 잠금과 참조 확인을 거친 뒤 자료가 없는 지표만 삭제 요청한다."""
        self.cursor.fetchone.side_effect = [SERIES_ROW, {"in_use": False}]
        self.cursor.rowcount = 1

        spec = catalog.delete_series(self.connection, "T10Y2Y")

        self.assertEqual(101, spec.id)
        calls = self.cursor.execute.call_args_list
        self.assertEqual(3, len(calls))
        self.assertIn("FOR UPDATE", calls[0].args[0])
        self.assertIn("macro_observation", calls[1].args[0])
        self.assertIn("macro_observation_status", calls[1].args[0])
        self.assertEqual((101, 101), calls[1].args[1])
        self.assertEqual(
            ("DELETE FROM public.macro_series WHERE id = %s", (101,)), calls[2].args
        )

    def test_delete_referenced_blocks_delete(self):
        """관측값 또는 상태 이력이 있으면 DELETE를 전달하지 않는다."""
        self.cursor.fetchone.side_effect = [SERIES_ROW, {"in_use": True}]

        with self.assertRaisesRegex(ValueError, "이력"):
            catalog.delete_series(self.connection, "T10Y2Y")

        self.assertFalse(
            any(
                call.args[0].lstrip().startswith("DELETE")
                for call in self.cursor.execute.call_args_list
            )
        )
        self.assertIs(ValueError, self.connection.__exit__.call_args.args[0])

    def test_delete_missing_raises_before_delete(self):
        """지표가 없으면 참조 확인이나 DELETE 없이 LookupError를 전달한다."""
        self.cursor.fetchone.return_value = None

        with self.assertRaises(LookupError):
            catalog.delete_series(self.connection, "T10Y2Y")

        self.assertEqual(1, self.cursor.execute.call_count)

    def test_delete_wrong_rowcount_rejected(self):
        """삭제된 행이 한 건이 아니면 정상 완료로 처리하지 않는다."""
        self.cursor.fetchone.side_effect = [SERIES_ROW, {"in_use": False}]
        self.cursor.rowcount = 0

        with self.assertRaisesRegex(RuntimeError, "삭제 결과"):
            catalog.delete_series(self.connection, "T10Y2Y")

        self.assertIs(RuntimeError, self.connection.__exit__.call_args.args[0])

    def test_repository_does_not_manage_transaction(self):
        """저장소 함수는 SQL만 전달하고 커밋·롤백·트랜잭션 시작은 맡지 않는다."""
        self.cursor.fetchone.return_value = SERIES_ROW

        repo.insert_series(self.cursor, SERIES_RECORD)

        self.cursor.execute.assert_called_once()
        self.connection.commit.assert_not_called()
        self.connection.rollback.assert_not_called()
        self.connection.__enter__.assert_not_called()


if __name__ == "__main__":
    unittest.main(verbosity=2)

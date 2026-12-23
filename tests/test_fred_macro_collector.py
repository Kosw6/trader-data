"""FRED 수동 실행기의 인자, 원본 저장, DB 등록, 연결 정리를 검증한다.

실제 API와 PostgreSQL은 사용하지 않는다. 수집 흐름 테스트에서는
임시 폴더와 공통 저장소를 실제로 사용해 gzip 원본을 저장하고 다시 읽는다.
DB 테스트는 SQL 전달과 트랜잭션 종료 인자를 확인하며 실제 롤백을 재현하지 않는다.
"""

import copy
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from psycopg2 import IntegrityError, OperationalError

from collectors.common import LocalPipelineStorage, content_hash
from collectors.fred.fred_client import FREDClient, FREDClientError
from jobs.fred import fred_macro_collector as worker
from repositories.raw_repository import read_raw_payload


SPEC_ROW = {
    "id": 101,
    "provider": "FRED",
    "external_series_id": "T10Y2Y",
    "name": "미국 국채 10년-2년 금리차",
    "category": "INTEREST_RATE_SPREAD",
    "frequency": "DAILY",
    "unit": "Percent",
    "seasonal_adjustment": "NSA",
    "country_code": "US",
}

SOURCE = {
    "provider": "FRED",
    "data_type": "MACRO_OBSERVATION",
    "external_id": "T10Y2Y-2025-01-02-2025-01-03",
    "pipeline_job_item_id": None,
    "storage_backend": "LOCAL",
    "storage_key": "fred/macro_observation/example.json.gz",
    "object_uri": "file:///fixture/example.json.gz",
    "object_size": 250,
    "content_hash": "a" * 64,
    "dedupe_key": "b" * 64,
    "collected_at": "2026-12-15T00:00:00+00:00",
    "processing_status": "COLLECTED",
}


def make_connection():
    """with 구문을 지원하는 가짜 DB 연결과 커서를 반환한다."""
    connection = MagicMock()
    connection.__enter__.return_value = connection
    connection.__exit__.return_value = False
    cursor = connection.cursor.return_value.__enter__.return_value
    return connection, cursor


def make_args(output_dir="pipeline_output/fred"):
    """테스트에서 공통으로 사용할 명령줄 해석 결과를 만든다."""
    return SimpleNamespace(
        series_id="T10Y2Y",
        start_date="2025-01-02",
        end_date="2025-01-03",
        output_dir=str(output_dir),
        page_size=2,
        max_pages=3,
    )


def make_bundle():
    """FREDClient가 반환하는 원본 페이지와 합친 관측값을 준비한다."""
    observations = [
        {"date": "2025-01-02", "value": "0.32"},
        {"date": "2025-01-03", "value": "."},
    ]
    return {
        "series_id": "T10Y2Y",
        "observation_start": "2025-01-02",
        "observation_end": "2025-01-03",
        "count": 2,
        "page_count": 1,
        "observations": copy.deepcopy(observations),
        "pages": [{"count": 2, "offset": 0, "observations": observations}],
    }


class OfflineTestCase(unittest.TestCase):
    def setUp(self):
        """모의 처리를 빠뜨려 실제 외부 연결이 발생하면 즉시 실패시킨다."""
        super().setUp()
        for target in (
            "requests.sessions.Session.request",
            "socket.create_connection",
            "psycopg2.connect",
            "storage.s3.publish",
        ):
            blocker = patch(
                target,
                side_effect=AssertionError(f"외부 연결이 차단되었습니다: {target}"),
            )
            blocker.start()
            self.addCleanup(blocker.stop)


class FREDCollectorArgumentsTest(OfflineTestCase):
    def parse(self, arguments):
        """실제 프로그램 실행 없이 sys.argv만 바꿔 인자 해석 함수를 실행한다."""
        with patch("sys.argv", ["fred_macro_collector", *arguments]):
            return worker.parse_args()

    def required_arguments(self):
        return [
            "--series-id", "T10Y2Y",
            "--start-date", "2025-01-02",
            "--end-date", "2025-01-03",
        ]

    def test_required_arguments_and_defaults(self):
        """필수 조건을 읽고 나머지 옵션에는 기본값을 적용한다."""
        args = self.parse(self.required_arguments())
        self.assertEqual("T10Y2Y", args.series_id)
        self.assertEqual("2025-01-02", args.start_date)
        self.assertEqual("2025-01-03", args.end_date)
        self.assertEqual("pipeline_output/fred", args.output_dir)
        self.assertEqual(100000, args.page_size)
        self.assertEqual(100, args.max_pages)

    def test_custom_output_and_pagination_options(self):
        """출력 경로와 페이지 옵션을 전달한 값으로 바꾼다."""
        args = self.parse(self.required_arguments() + [
            "--output-dir", "custom/fred",
            "--page-size", "2",
            "--max-pages", "3",
        ])
        self.assertEqual("custom/fred", args.output_dir)
        self.assertEqual(2, args.page_size)
        self.assertEqual(3, args.max_pages)

    def test_each_required_argument_is_checked(self):
        """시리즈·시작일·종료일 중 하나라도 빠지면 실행 인자 오류로 종료한다."""
        original = self.required_arguments()
        for index in (0, 2, 4):
            with self.subTest(missing=original[index]):
                arguments = original[:index] + original[index + 2:]
                with redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as caught:
                        self.parse(arguments)
                self.assertEqual(2, caught.exception.code)

    def test_pagination_options_require_integers(self):
        """페이지 옵션에 정수가 아닌 값을 입력하면 거절한다."""
        for option in ("--page-size", "--max-pages"):
            with self.subTest(option=option):
                with redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as caught:
                        self.parse(self.required_arguments() + [option, "abc"])
                self.assertEqual(2, caught.exception.code)


class FREDSourceRegistrationTest(OfflineTestCase):
    def setUp(self):
        super().setUp()
        self.connection, self.cursor = make_connection()

    def test_registers_multiple_sources_without_changing_input(self):
        """기존 저장소 SQL을 호출하고 반환된 DB ID와 파일 정보를 연결한다."""
        sources = [
            copy.deepcopy(SOURCE),
            dict(SOURCE, external_id="second", object_uri="file:///fixture/second.json.gz"),
        ]
        original = copy.deepcopy(sources)
        self.cursor.fetchone.side_effect = [(501,), (502,)]

        registered = worker.register_sources(self.connection, sources)

        self.assertEqual([501, 502], [row["id"] for row in registered])
        self.assertEqual(
            [row["object_uri"] for row in sources],
            [row["object_uri"] for row in registered],
        )
        self.assertEqual(sources, original)
        self.assertEqual(2, self.cursor.execute.call_count)
        first_sql, first_parameters = self.cursor.execute.call_args_list[0].args
        self.assertIn("INSERT INTO source_object", first_sql)
        self.assertEqual("FRED", first_parameters[0])
        self.assertEqual(SOURCE["object_uri"], first_parameters[6])
        self.assertEqual(SOURCE["dedupe_key"], first_parameters[9])
        self.assertIsNone(self.connection.__exit__.call_args.args[0])

    def test_later_insert_failure_does_not_return_partial_success(self):
        """두 번째 INSERT 실패를 호출자와 트랜잭션 종료 지점에 전달한다."""
        self.cursor.fetchone.return_value = (501,)
        self.cursor.execute.side_effect = [None, IntegrityError("test failure")]

        with self.assertRaises(IntegrityError):
            worker.register_sources(self.connection, [dict(SOURCE), dict(SOURCE)])

        self.assertEqual(2, self.cursor.execute.call_count)
        # 실제 롤백 여부는 DB 통합 검증 범위다. 여기서는 예외 전달을 확인한다.
        self.assertIs(IntegrityError, self.connection.__exit__.call_args.args[0])

    def test_transaction_exit_failure_does_not_report_success(self):
        """트랜잭션 종료 시 오류가 나면 등록 결과를 성공으로 반환하지 않는다."""
        self.cursor.fetchone.return_value = (501,)
        self.connection.__exit__.side_effect = OperationalError("commit unconfirmed")

        with self.assertRaises(OperationalError):
            worker.register_sources(self.connection, [dict(SOURCE)])


class FREDCollectionFlowTest(OfflineTestCase):
    def setUp(self):
        """가짜 DB·클라이언트와 실제 임시 파일 저장소를 준비한다."""
        super().setUp()
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        environment = patch.dict(os.environ, {
            "RAW_STORAGE_BACKEND": "LOCAL",
            "RAW_STORAGE_BASE_URI": "",
            "RAW_STORAGE_COMPRESSION": "gzip",
        })
        environment.start()
        self.addCleanup(environment.stop)

        self.storage = LocalPipelineStorage(self.temp.name)
        self.args = make_args(self.temp.name)
        self.connection, self.cursor = make_connection()
        self.cursor.fetchone.side_effect = [dict(SPEC_ROW), (501,)]
        self.client = MagicMock(spec=FREDClient)
        self.bundle = make_bundle()
        self.client.get_observations.return_value = copy.deepcopy(self.bundle)

    def run_once(self):
        return worker.run_once(self.connection, self.client, self.storage, self.args)

    def gzip_files(self):
        return list(Path(self.temp.name).rglob("*.json.gz"))

    def test_run_once_saves_gzip_raw_and_registers_metadata(self):
        """카탈로그 조회부터 gzip 저장·파일 정보 INSERT까지 실제 함수를 연결한다."""
        result = self.run_once()

        self.assertEqual("COLLECTED", result["status"])
        self.assertEqual(2, result["summary"]["count"])
        self.assertEqual(501, result["source_objects"][0]["id"])
        self.client.get_observations.assert_called_once_with(
            "T10Y2Y", "2025-01-02", "2025-01-03", page_size=2, max_pages=3
        )
        files = self.gzip_files()
        self.assertEqual(1, len(files))
        self.assertEqual(files[0].stat().st_size, result["source_objects"][0]["object_size"])
        expected_raw = {
            key: self.bundle[key]
            for key in (
                "series_id", "observation_start", "observation_end",
                "count", "page_count", "pages",
            )
        }
        insert_sql, parameters = self.cursor.execute.call_args.args
        self.assertIn("INSERT INTO source_object", insert_sql)
        source = {
            "storage_backend": parameters[4],
            "object_uri": result["source_objects"][0]["object_uri"],
            "object_size": parameters[7],
            "content_hash": parameters[8],
        }
        self.assertEqual(expected_raw, read_raw_payload(source))
        self.assertEqual(content_hash(expected_raw), source["content_hash"])
        self.assertEqual(self.bundle, self.client.get_observations.return_value)
        # 원본의 숫자 문자열과 결측 표식은 이 단계에서 변환하지 않는다.
        self.assertEqual(
            ["0.32", "."],
            [row["value"] for row in expected_raw["pages"][0]["observations"]],
        )

    def test_missing_catalog_entry_stops_before_collection(self):
        """등록되지 않은 지표라면 API 호출과 원본 저장을 시작하지 않는다."""
        self.cursor.fetchone.side_effect = [None]

        with self.assertRaises(LookupError):
            self.run_once()

        self.client.get_observations.assert_not_called()
        self.assertEqual([], self.gzip_files())
        self.assertEqual(1, self.cursor.execute.call_count)

    def test_api_failure_does_not_write_raw_or_insert_metadata(self):
        """수집 실패 시 카탈로그 조회 이후 파일 저장과 INSERT를 진행하지 않는다."""
        self.client.get_observations.side_effect = FREDClientError("test failure")

        with self.assertRaises(FREDClientError):
            self.run_once()

        self.assertEqual([], self.gzip_files())
        self.assertEqual(1, self.cursor.execute.call_count)

    def test_storage_failure_does_not_insert_metadata(self):
        """원본 저장에 실패하면 존재하지 않는 파일 정보를 DB에 등록하지 않는다."""
        with patch.object(self.storage, "write_raw_json", side_effect=OSError("disk failure")):
            with self.assertRaises(OSError):
                self.run_once()

        self.assertEqual(1, self.cursor.execute.call_count)
        self.assertEqual([], self.gzip_files())

    def test_database_failure_preserves_already_written_raw(self):
        """파일 저장 후 SQL 실패가 나도 재처리에 사용할 원본 파일은 유지한다."""
        self.cursor.execute.side_effect = [None, OperationalError("insert failure")]

        with self.assertRaises(OperationalError):
            self.run_once()

        self.assertEqual(1, len(self.gzip_files()))
        self.assertIs(OperationalError, self.connection.__exit__.call_args.args[0])

    def test_identical_runs_submit_same_hash_and_dedupe_key(self):
        """수집 시각이 달라도 동일 내용이면 같은 해시·중복 식별자를 전달한다."""
        self.cursor.fetchone.side_effect = [dict(SPEC_ROW), (501,), dict(SPEC_ROW), (501,)]

        self.run_once()
        self.run_once()

        inserts = [
            call for call in self.cursor.execute.call_args_list
            if "INSERT INTO source_object" in call.args[0]
        ]
        self.assertEqual(2, len(inserts))
        first, second = [call.args[1] for call in inserts]
        self.assertEqual(first[8], second[8])
        self.assertEqual(first[9], second[9])
        self.assertEqual(1, len(self.gzip_files()))

    def test_zero_observations_still_preserves_empty_raw_response(self):
        """정상 조회 결과가 0건인 경우에도 빈 원본 응답을 기록한다."""
        self.client.get_observations.return_value = {
            **self.bundle,
            "count": 0,
            "observations": [],
            "pages": [{"count": 0, "offset": 0, "observations": []}],
        }

        result = self.run_once()

        self.assertEqual(0, result["summary"]["count"])
        self.assertEqual("COLLECTED", result["status"])
        self.assertEqual(1, len(self.gzip_files()))


class FREDCollectorMainTest(OfflineTestCase):
    def setUp(self):
        """main이 만드는 객체와 설정 로딩을 대체해 연결 정리만 검증한다."""
        super().setUp()
        environment = patch.dict(os.environ, {"FRED_API_KEY": "fake-test-key"})
        environment.start()
        self.addCleanup(environment.stop)

        self.args = make_args()
        self.connection, _ = make_connection()
        self.client = MagicMock(spec=FREDClient)
        self.storage = MagicMock(spec=LocalPipelineStorage)
        self.result = {
            "status": "COLLECTED",
            "summary": {"series_id": "T10Y2Y", "count": 2},
            "source_objects": [{"id": 501, "object_uri": "file:///fixture/raw.json.gz"}],
        }
        replacements = {
            "parse_args": {"return_value": self.args},
            "load_dotenv": {"return_value": False},
            "build_storage_at_path": {"return_value": self.storage},
            "connect_database": {"return_value": self.connection},
            "FREDClient": {"return_value": self.client},
            "run_once": {"return_value": self.result},
        }
        self.mocks = {}
        for name, options in replacements.items():
            replacement = patch.object(worker, name, **options)
            self.mocks[name] = replacement.start()
            self.addCleanup(replacement.stop)

        output = patch("sys.stdout", new_callable=io.StringIO)
        self.output = output.start()
        self.addCleanup(output.stop)

    def test_main_outputs_result_and_closes_both_resources(self):
        """설정 경로와 객체 전달을 확인하고 클라이언트→DB 순으로 닫는다."""
        closed = []
        self.client.close.side_effect = lambda: closed.append("client")
        self.connection.close.side_effect = lambda: closed.append("database")

        worker.main()

        self.mocks["load_dotenv"].assert_called_once_with(
            Path(worker.__file__).resolve().parents[2] / ".env"
        )
        self.mocks["build_storage_at_path"].assert_called_once_with(self.args.output_dir)
        self.mocks["FREDClient"].assert_called_once_with("fake-test-key")
        self.mocks["run_once"].assert_called_once_with(
            self.connection, self.client, self.storage, self.args
        )
        self.assertEqual(["client", "database"], closed)
        self.assertEqual(self.result, json.loads(self.output.getvalue()))
        self.assertNotIn("fake-test-key", self.output.getvalue())

    def test_missing_key_stops_before_creating_resources(self):
        """키가 없거나 공백이면 저장소·DB·클라이언트를 생성하지 않는다."""
        for value in ("", "   "):
            with self.subTest(value=value):
                with patch.dict(os.environ, {"FRED_API_KEY": value}):
                    with self.assertRaisesRegex(ValueError, "FRED_API_KEY"):
                        worker.main()
        for name in ("build_storage_at_path", "connect_database", "FREDClient", "run_once"):
            self.mocks[name].assert_not_called()

    def test_storage_creation_failure_stops_before_database_connect(self):
        """저장소 설정 오류가 있으면 DB 접속이나 수집을 시작하지 않는다."""
        self.mocks["build_storage_at_path"].side_effect = ValueError("storage config")
        with self.assertRaises(ValueError):
            worker.main()
        self.mocks["connect_database"].assert_not_called()
        self.mocks["FREDClient"].assert_not_called()

    def test_database_connection_failure_does_not_create_http_client(self):
        """DB 연결이 실패하면 HTTP 클라이언트와 수집을 시작하지 않는다."""
        self.mocks["connect_database"].side_effect = OperationalError("connect failure")
        with self.assertRaises(OperationalError):
            worker.main()
        self.mocks["FREDClient"].assert_not_called()
        self.mocks["run_once"].assert_not_called()

    def test_client_creation_failure_still_closes_database(self):
        """클라이언트 생성에 실패해도 먼저 열린 DB 연결은 닫는다."""
        self.mocks["FREDClient"].side_effect = ValueError("client config")
        with self.assertRaises(ValueError):
            worker.main()
        self.connection.close.assert_called_once_with()
        self.mocks["run_once"].assert_not_called()

    def test_collection_failures_close_resources_without_success_output(self):
        """지표 조회·HTTP·파일·SQL 오류 모두 연결을 정리하고 성공 출력을 막는다."""
        for error in (
            LookupError("missing series"),
            FREDClientError("api failure"),
            OSError("disk failure"),
            OperationalError("insert failure"),
        ):
            with self.subTest(error=type(error).__name__):
                self.client.close.reset_mock()
                self.connection.close.reset_mock()
                self.mocks["run_once"].side_effect = error
                with self.assertRaises(type(error)):
                    worker.main()
                self.client.close.assert_called_once_with()
                self.connection.close.assert_called_once_with()
                self.assertEqual("", self.output.getvalue())

    def test_client_close_failure_still_closes_database(self):
        """HTTP 세션 정리 중 예외가 나도 바깥 finally가 DB 연결을 닫는다."""
        self.client.close.side_effect = RuntimeError("close failure")
        with self.assertRaises(RuntimeError):
            worker.main()
        self.connection.close.assert_called_once_with()
        self.assertEqual("", self.output.getvalue())


if __name__ == "__main__":
    unittest.main(verbosity=2)

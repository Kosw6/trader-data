import copy
import unittest
from unittest.mock import MagicMock, call, patch

import requests

from collectors.fred.fred_client import FREDClient, FREDClientError


def make_page(offset, days, count=5):
    """날짜 목록을 받아 가짜 FRED 페이지 응답을 만든다."""
    return {
        "count": count,
        "offset": offset,
        "limit": 2,
        "realtime_start": "2026-12-15",
        "realtime_end": "2026-12-15",
        "observations": [
            {
                "date": f"2025-01-{day:02d}",
                "value": "-0.50",
            }
            for day in days
        ],
    }


def make_response(payload=None, *, status=200, headers=None):
    """requests의 HTTP 응답처럼 동작하는 가짜 객체를 만든다."""
    response = MagicMock()

    response.status_code = status
    response.headers = headers or {}
    response.json.return_value = payload

    # with session.get(...) as response 구문을 지원한다.
    response.__enter__.return_value = response
    response.__exit__.return_value = False

    return response


class FREDClientTest(unittest.TestCase):
    def setUp(self):
        """각 테스트를 실행하기 전에 새로운 클라이언트와 가짜 환경을 준비한다."""
        # 실제 HTTP 세션 대신 가짜 세션을 사용한다.
        session_patch = patch(
            "collectors.fred.fred_client.requests.Session"
        )
        self.session = session_patch.start().return_value
        self.addCleanup(session_patch.stop)

        # 재시도 대기도 실제로 기다리지 않고 호출 기록만 남긴다.
        sleep_patch = patch(
            "collectors.fred.fred_client.time.sleep"
        )
        self.sleep = sleep_patch.start()
        self.addCleanup(sleep_patch.stop)

        self.client = FREDClient(
            "test-key",
            max_attempts=3,
        )
        self.addCleanup(self.client.close)

        self.replies = iter([])
        self.sent_params = []

        # session.get()을 호출하면 _fake_get()이 실행된다.
        self.session.get.side_effect = self._fake_get

    def _fake_get(self, url, *, params, **kwargs):
        """요청을 기록하고, 준비해둔 가짜 응답을 하나씩 반환한다."""
        # params는 다음 페이지에서 변경되므로 복사해서 기록한다.
        self.sent_params.append(dict(params))

        reply = next(self.replies)

        if isinstance(reply, Exception):
            raise reply

        return reply

    def fetch(self, **options):
        """모든 테스트에서 사용하는 공통 조회 조건이다."""
        return self.client.get_observations(
            "T10Y2Y",
            "2025-01-01",
            "2025-01-31",
            page_size=2,
            **options,
        )

    def offsets(self):
        """실제로 요청한 offset 목록을 반환한다."""
        return [
            params["offset"]
            for params in self.sent_params
        ]

    def test_collects_all_pages_and_preserves_raw_pages(self):
        """2건, 2건, 1건을 받아 전체 5건을 완성한다."""
        pages = [
            make_page(0, [2, 3]),
            make_page(2, [6, 7]),
            make_page(4, [8]),
        ]
        original = copy.deepcopy(pages)

        self.replies = iter(
            make_response(page)
            for page in pages
        )

        result = self.fetch()

        self.assertEqual([0, 2, 4], self.offsets())
        self.assertEqual(5, result["count"])
        self.assertEqual(3, result["page_count"])
        self.assertEqual(5, len(result["observations"]))

        # 원본 응답의 내용이 변경되지 않았는지 확인한다.
        self.assertEqual(original, result["pages"])
        self.assertEqual(original, pages)

        # 음수 값을 그대로 보존한다.
        self.assertEqual(
            "-0.50",
            result["observations"][0]["value"],
        )

        self.assertEqual(
            [call(0.6), call(0.6)],
            self.sleep.call_args_list,
        )

    def test_empty_result_is_success(self):
        """조회 대상 자체가 0건이면 정상적인 빈 결과다."""
        self.replies = iter([
            make_response(
                make_page(0, [], count=0)
            )
        ])

        result = self.fetch()

        self.assertEqual(0, result["count"])
        self.assertEqual([], result["observations"])
        self.assertEqual(1, result["page_count"])
        self.assertEqual([0], self.offsets())
        self.sleep.assert_not_called()

    def test_wrong_offset_is_rejected(self):
        """offset 0을 요청했는데 다른 위치가 오면 중단한다."""
        self.replies = iter([
            make_response(
                make_page(1, [2], count=1)
            )
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "offset",
        ):
            self.fetch()

    def test_empty_page_before_completion_is_rejected(self):
        """전체 5건이 있다고 했는데 빈 페이지를 받으면 중단한다."""
        self.replies = iter([
            make_response(
                make_page(0, [])
            )
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "빈 페이지",
        ):
            self.fetch()

    def test_duplicate_date_between_pages_is_rejected(self):
        """앞 페이지의 날짜가 다음 페이지에 다시 나오면 중단한다."""
        self.replies = iter([
            make_response(
                make_page(0, [2, 3], count=3)
            ),
            make_response(
                make_page(2, [3], count=3)
            ),
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "중복",
        ):
            self.fetch()

    def test_changed_total_count_is_rejected(self):
        """수집 중 전체 건수가 바뀐 응답을 섞지 않는다."""
        self.replies = iter([
            make_response(
                make_page(0, [2, 3], count=5)
            ),
            make_response(
                make_page(2, [6, 7], count=6)
            ),
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "전체 건수",
        ):
            self.fetch()

    def test_page_limit_does_not_return_partial_success(self):
        """최대 페이지 수에 도달하면 일부 결과를 성공으로 반환하지 않는다."""
        self.replies = iter([
            make_response(
                make_page(0, [2, 3])
            )
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "최대 페이지",
        ):
            self.fetch(max_pages=1)

        self.assertEqual([0], self.offsets())

    def test_http_400_is_not_retried(self):
        """잘못된 요청은 반복하지 않는다."""
        self.replies = iter([
            make_response(status=400)
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "HTTP 400",
        ):
            self.fetch()

        self.assertEqual(
            1,
            self.session.get.call_count,
        )
        self.sleep.assert_not_called()

    def test_timeout_stops_after_three_attempts(self):
        """최초 요청을 포함해 3번 실패하면 중단한다."""
        self.replies = iter([
            requests.Timeout("test-key"),
            requests.Timeout("test-key"),
            requests.Timeout("test-key"),
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "최대 3회",
        ) as caught:
            self.fetch()

        self.assertEqual([0, 0, 0], self.offsets())

        self.assertEqual(
            [call(1), call(2)],
            self.sleep.call_args_list,
        )

        self.assertNotIn(
            "test-key",
            str(caught.exception),
        )

    def test_retry_after_is_respected(self):
        """429 응답의 대기 시간 뒤에 같은 페이지를 다시 요청한다."""
        self.replies = iter([
            make_response(
                status=429,
                headers={"Retry-After": "2"},
            ),
            make_response(
                make_page(0, [2], count=1)
            ),
        ])

        result = self.fetch()

        self.assertEqual(1, result["count"])
        self.assertEqual([0, 0], self.offsets())
        self.sleep.assert_called_once_with(2)

    def test_long_retry_after_stops_without_early_retry(self):
        """대기 상한보다 긴 시간을 요구하면 조기 재요청하지 않는다."""
        self.replies = iter([
            make_response(
                status=429,
                headers={"Retry-After": "120"},
            )
        ])

        with self.assertRaisesRegex(
            FREDClientError,
            "30초",
        ):
            self.fetch()

        self.assertEqual(
            1,
            self.session.get.call_count,
        )
        self.sleep.assert_not_called()

    def test_failed_second_page_retries_same_offset(self):
        """두 번째 페이지 실패 시 offset을 건너뛰지 않는다."""
        self.replies = iter([
            make_response(
                make_page(0, [2, 3], count=3)
            ),
            make_response(status=500),
            make_response(
                make_page(2, [6], count=3)
            ),
        ])

        result = self.fetch()

        self.assertEqual(3, result["count"])
        self.assertEqual([0, 2, 2], self.offsets())

        self.assertEqual(
            [call(0.6), call(1)],
            self.sleep.call_args_list,
        )

    def test_invalid_json_is_rejected(self):
        """HTTP 성공이어도 JSON이 깨져 있으면 실패다."""
        response = make_response()
        response.json.side_effect = ValueError(
            "invalid JSON"
        )
        self.replies = iter([response])

        with self.assertRaisesRegex(
            FREDClientError,
            "JSON",
        ):
            self.fetch()

        self.assertEqual(
            1,
            self.session.get.call_count,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
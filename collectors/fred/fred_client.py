import time
from datetime import date
from email.utils import parsedate_to_datetime

import requests


class FREDClientError(Exception):
    """FRED 요청 실패를 호출자에게 전달하는 예외."""


class FREDClient:
    #시리즈 조회용
    SERIES_URL = "https://api.stlouisfed.org/fred/series"
    #관측값 조회용
    URL = "https://api.stlouisfed.org/fred/series/observations"
    

    # 일시적 오류로 보고 재시도할 HTTP 상태 코드
    RETRYABLE_STATUS = {429, 500, 502, 503, 504}

    # 한 번의 재시도 대기 시간 상한
    MAX_WAIT_SECONDS = 30

    def __init__(self,api_key: str, *,max_attempts: int = 3):
        """
        인자:
            api_key: FRED API 키.
            max_attempts: 최초 요청을 포함한 최대 시도 횟수.
        """
        #string형식과 비어있는지 확인
        if not isinstance(api_key,str) or not api_key.strip():
            raise ValueError("FRED API 키가 필요합니다.")

        #재시도용 횟수 검사
        if type(max_attempts) is not int or not 1 <= max_attempts <= 5:
            raise ValueError("max_attempts는 1~5 사이의 정수여야 합니다.")
        
        self.api_key = api_key.strip()
        self.max_attempts = max_attempts
        #api요청에 사용할 세션 저장
        self.session = requests.Session()

    

    def get_series_metadata(self, series_id):
        """시리즈의 이름·단위·주기 등 메타데이터를 조회한다."""
        if not isinstance(series_id, str) or not series_id.strip():
            raise ValueError("시리즈 ID가 필요합니다.")

        series_id = series_id.strip().upper()

        payload = self._request_json(
            {
                "api_key": self.api_key,
                "file_type": "json",
                "series_id": series_id,
            },
            metadata=True,
        )

        rows = payload["seriess"]

        if (
            len(rows) != 1
            or not isinstance(rows[0], dict)
            or rows[0].get("id") != series_id
        ):
            raise FREDClientError(
                "요청한 지표의 메타데이터를 확인하지 못했습니다."
            )

        return rows[0]
    
    def get_observations(
    self,
    series_id: str,
    start_date: str,
    end_date: str,
    *,
    page_size: int = 100000,
    max_pages: int = 100,
    ) -> dict:
        """
        여러 페이지의 관측값을 받아 전체 수집 결과를 반환한다.

        인자:
            series_id: 조회할 시리즈 ID.
            start_date: 조회 시작일.
            end_date: 조회 종료일.
            page_size: 한 페이지에서 요청할 최대 건수.
            max_pages: 무한 반복을 막기 위한 최대 페이지 수.

        반환:
            observations: 모든 페이지의 관측값을 합친 목록.
            pages: 각 페이지의 원본 응답 목록.
            count: 전체 관측값 개수.
            page_count: 실제로 받은 페이지 수.
        """
        if not isinstance(series_id, str) or not series_id.strip():
            raise ValueError("시리즈 ID가 필요합니다.")

        if type(page_size) is not int or not 1 <= page_size <= 100000:
            raise ValueError(
                "page_size는 1~100000 사이의 정수여야 합니다."
            )

        if type(max_pages) is not int or max_pages < 1:
            raise ValueError("max_pages는 1 이상의 정수여야 합니다.")

        start = date.fromisoformat(start_date)
        end = date.fromisoformat(end_date)

        if start > end:
            raise ValueError("시작일은 종료일보다 늦을 수 없습니다.")

        params = {
            "api_key": self.api_key,
            "file_type": "json",
            "series_id": series_id.strip(),
            "observation_start": start.isoformat(),
            "observation_end": end.isoformat(),
            "sort_order": "asc",
            "limit": page_size,
        }

        offset = 0
        total_count = None
        revision = None

        pages = []
        observations = []
        last_date = None

        for page_number in range(max_pages):
            # 지금까지 받은 건수 다음부터 요청한다.
            params["offset"] = offset

            # 이 페이지가 실패하면 기존 HTTP 재시도 로직이 적용된다.
            page = self._request_json(params)

            if (
                type(page.get("offset")) is not int
                or page["offset"] != offset
            ):
                raise FREDClientError(
                    "요청한 offset과 응답 offset이 다릅니다."
                )

            page_revision = (
                page.get("realtime_start"),
                page.get("realtime_end"),
            )

            if total_count is None:
                # 첫 응답에서 전체 건수와 판본 기간을 기억한다.
                total_count = page["count"]
                revision = page_revision

            elif (
                page["count"] != total_count
                or page_revision != revision
            ):
                raise FREDClientError(
                    "수집 중 전체 건수나 판본 기간이 변경됐습니다."
                )

            rows = page["observations"]

            if (
                len(rows) > page_size
                or offset + len(rows) > total_count
            ):
                raise FREDClientError(
                    "응답 건수가 요청 범위와 맞지 않습니다."
                )

            if not rows and offset < total_count:
                raise FREDClientError(
                    "받을 데이터가 남아 있는데 빈 페이지가 왔습니다."
                )

            # 날짜를 검사하되 원본 row 자체는 수정하지 않는다.
            try:
                for row in rows:
                    observed = date.fromisoformat(row["date"])

                    if not start <= observed <= end:
                        raise FREDClientError(
                            "조회 기간 밖의 관측값이 왔습니다."
                        )

                    if last_date is not None and observed <= last_date:
                        raise FREDClientError(
                            "날짜가 중복되거나 순서가 뒤바뀌었습니다."
                        )

                    last_date = observed

            except (KeyError, TypeError, ValueError):
                raise FREDClientError(
                    "관측값의 날짜 형식이 올바르지 않습니다."
                ) from None

            # 페이지 원본은 그대로 보관한다.
            pages.append(page)

            # 관측값은 하나의 목록으로 합친다.
            observations.extend(rows)

            # 요청한 page_size 대신 실제 받은 건수만큼 이동한다.
            offset += len(rows)

            if offset == total_count:
                return {
                    "series_id": series_id.strip(),
                    "observation_start": start.isoformat(),
                    "observation_end": end.isoformat(),
                    "count": total_count,
                    "page_count": len(pages),
                    "observations": observations,
                    "pages": pages,
                }

            if page_number + 1 < max_pages:
                time.sleep(0.6)

        raise FREDClientError(
            "최대 페이지 수에 도달해 전체 수집을 완료하지 못했습니다."
        )


    def _request_json(
        self,
        params: dict,
        *,
        metadata: bool = False,
    ) -> dict:
        """관측값 또는 메타데이터 JSON을 요청한다."""
        url = self.SERIES_URL if metadata else self.URL
        root_key = "seriess" if metadata else "observations"

        for attempt in range(1, self.max_attempts + 1):
            retry_after = None

            try:
                with self.session.get(
                    url,
                    params=params,
                    timeout=(5, 20),
                    allow_redirects=False,
                ) as response:
                    status = response.status_code

                    if status == 200:
                        try:
                            payload = response.json()
                        except ValueError:
                            raise FREDClientError(
                                "FRED 응답이 올바른 JSON이 아닙니다."
                            ) from None

                        # 한 페이지의 기본 응답 구조를 검사한다.
                        if (
                            not isinstance(payload, dict)
                            or not isinstance(
                                payload.get(root_key), list
                            )
                        ):
                            raise FREDClientError(
                                "FRED 응답 구조가 예상과 다릅니다."
                            )

                        # count는 관측값 응답에서만 검사한다.
                        if not metadata:
                            count = payload.get("count")

                            if type(count) is not int or count < 0:
                                raise FREDClientError(
                                    "FRED 응답 건수가 올바르지 않습니다."
                                )

                        return payload

                    if status not in self.RETRYABLE_STATUS:
                        raise FREDClientError(
                            f"재시도하지 않는 FRED 오류입니다. HTTP {status}"
                        )

                    reason = f"FRED 일시 오류입니다. HTTP {status}"
                    retry_after = response.headers.get("Retry-After")

            except (requests.Timeout, requests.ConnectionError):
                reason = "FRED 연결 실패 또는 응답 시간 초과입니다."

            except requests.RequestException:
                # 원래 예외의 URL에 포함될 수 있는 API 키를 노출하지 않는다.
                raise FREDClientError(
                    "FRED 요청 처리에 실패했습니다."
                ) from None

            if attempt == self.max_attempts:
                raise FREDClientError(
                    f"{reason} 최대 {self.max_attempts}회 시도 후 중단했습니다."
                ) from None

            # 응답 연결을 닫은 다음 재시도까지 기다린다.
            self._wait_before_retry(attempt, retry_after)

        raise FREDClientError("FRED 요청을 완료하지 못했습니다.")

    def _wait_before_retry(
        self,
        attempt: int,
        retry_after: str | None,
    ):
        """지수 백오프와 서버가 지정한 대기 시간을 반영한다."""
        # 첫 실패 후 1초, 두 번째 실패 후 2초 대기
        delay = 2 ** (attempt - 1)

        if retry_after is not None:
            value = retry_after.strip()

            try:
                if value.isdigit():
                    # Retry-After가 대기할 초 단위로 전달된 경우
                    server_wait = int(value)
                else:
                    # Retry-After가 HTTP 날짜 형식으로 전달된 경우
                    retry_at = parsedate_to_datetime(value)

                    if retry_at.tzinfo is None:
                        raise ValueError("시간대 없는 Retry-After")

                    server_wait = retry_at.timestamp() - time.time()

            except (TypeError, ValueError, OverflowError):
                raise FREDClientError(
                    "Retry-After를 해석하지 못해 재시도를 중단했습니다."
                ) from None

            delay = max(delay, server_wait)

        if delay > self.MAX_WAIT_SECONDS:
            # 서버가 요구한 시간보다 먼저 재요청하지 않고 이번 실행을 종료한다.
            raise FREDClientError(
                "재시도 대기 시간이 30초를 초과해 이번 수집을 중단했습니다."
            )

        time.sleep(delay)

    def close(self):
        """사용한 HTTP 세션을 닫는다."""
        self.session.close()
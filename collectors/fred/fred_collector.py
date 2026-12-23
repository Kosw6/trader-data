from datetime import datetime, timezone

from collectors.common import LocalPipelineStorage
from collectors.fred.fred_client import FREDClient
from collectors.fred.series_catalog import SeriesSpec


def collect_fred(
    client: FREDClient,
    storage: LocalPipelineStorage,
    spec: SeriesSpec,
    start_date: str,
    end_date: str,
    *,
    page_size: int = 100000,
    max_pages: int = 100,
) -> dict:
    """FRED 관측값을 수집하고 공통 저장소에 원본 JSON을 저장한다.

    인자:
        client: FRED API 요청을 담당하는 클라이언트.
        storage: 원본 파일 저장을 담당하는 공통 저장소 객체.
        spec: DB에서 조회한 지표 정보.
        start_date: 조회 시작일. YYYY-MM-DD 형식.
        end_date: 조회 종료일. YYYY-MM-DD 형식.
        page_size: 한 페이지의 최대 요청 건수.
        max_pages: 수집할 최대 페이지 수.

    반환:
        source_object: 저장한 원본 파일 정보 목록.
        summary: 조회한 시리즈와 기간, 관측값·페이지 수.

    실패:
        조회나 저장에 실패하면 예외를 호출자에게 전달한다.
        관측값과 원본 파일 정보를 DB에 등록하는 작업은 포함하지 않는다.
    """
    if spec.provider != "FRED":
        raise ValueError("FRED에 등록된 지표만 수집할 수 있습니다.")

    # 전체 페이지 수신과 기본 응답 검증은 클라이언트가 담당한다.
    # 조회에 실패하면 아래 저장 단계로 넘어가지 않는다.
    result = client.get_observations(
        spec.external_series_id,
        start_date,
        end_date,
        page_size=page_size,
        max_pages=max_pages,
    )

    collected_at = datetime.now(timezone.utc)

    # 조회 조건과 페이지별 원본 JSON을 함께 보존한다.
    # 페이지 내부의 문자열 값은 그대로 두고 ETL에서 변환한다.
    payload = {
        "series_id": result["series_id"],
        "observation_start": result["observation_start"],
        "observation_end": result["observation_end"],
        "count": result["count"],
        "page_count": result["page_count"],
        "pages": result["pages"],
    }

    # 어떤 지표의 어느 기간을 수집한 파일인지 구분한다.
    external_id = (
        f"{result['series_id']}-"
        f"{result['observation_start']}-"
        f"{result['observation_end']}"
    )

    # JSON 저장, gzip 압축, 해시 계산은 기존 공통 기능을 사용한다.
    source_object = storage.write_raw_json(
        provider="FRED",
        data_type="MACRO_OBSERVATION",
        external_id=external_id,
        payload=payload,
        collected_at=collected_at,
    )

    return {
        "source_object": [source_object],
        "summary": {
            "series_id": result["series_id"],
            "observation_start": result["observation_start"],
            "observation_end": result["observation_end"],
            "count": result["count"],
            "page_count": result["page_count"],
        },
    }
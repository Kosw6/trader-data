from dataclasses import dataclass

from psycopg2.errors import UniqueViolation
from psycopg2.extras import RealDictCursor

from repositories import macro_series_repository as repo


@dataclass(frozen=True)
class SeriesSpec:
    """DB에 등록된 지표 정보를 담는 객체."""

    id: int
    provider: str
    external_series_id: str
    name: str
    category: str
    frequency: str
    unit: str
    seasonal_adjustment: str | None
    country_code: str


# 지표 목록이 아니라 FRED 주기 코드를 내부 표현으로 바꾸는 표다.
FREQUENCY_NAMES = {
    "D": "DAILY",
    "W": "WEEKLY",
    "BW": "BIWEEKLY",
    "M": "MONTHLY",
    "Q": "QUARTERLY",
    "SA": "SEMIANNUAL",
    "A": "ANNUAL",
}


def required_text(value, maximum, label):
    """필수 문자열의 공백과 최대 길이를 검사한다."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{label}이 필요합니다.")

    value = value.strip()

    if len(value) > maximum:
        raise ValueError(
            f"{label}은 {maximum}자 이하여야 합니다."
        )

    return value


def normalize_series_id(series_id):
    """시리즈 ID의 공백을 제거하고 대문자로 통일한다."""
    return required_text(
        series_id,
        100,
        "시리즈 ID",
    ).upper()


def validate_series_for_create(
    client,
    series_id,
    *,
    category,
    country_code,
    name=None,
):
    """
    등록 요청과 FRED 메타데이터를 검사한다.

    인자:
        client: FREDClient 객체.
        series_id: 등록할 시리즈 ID.
        category: 관리자가 지정한 분류.
        country_code: 관리자가 지정한 국가 코드.
        name: 표시 이름. 생략하면 FRED의 제목을 사용한다.

    반환:
        Repository에 전달할 지표 정보 딕셔너리.

    이 함수는 DB에 저장하지 않는다.
    """
    series_id = normalize_series_id(series_id)
    category = required_text(category, 50, "분류")
    country_code = required_text(
        country_code,
        2,
        "국가 코드",
    ).upper()

    if (
        len(country_code) != 2
        or not country_code.isascii()
        or not country_code.isalpha()
    ):
        raise ValueError(
            "국가 코드는 영문 두 글자여야 합니다."
        )

    if name is not None:
        name = required_text(name, 255, "표시 이름")

    # FRED에서 실제 지표의 메타데이터를 조회한다.
    metadata = client.get_series_metadata(series_id)

    if (
        not isinstance(metadata, dict)
        or metadata.get("id") != series_id
    ):
        raise ValueError(
            "요청한 지표와 FRED 메타데이터가 일치하지 않습니다."
        )

    short = required_text(
        metadata.get("frequency_short"),
        2,
        "FRED 주기",
    )
    frequency = FREQUENCY_NAMES.get(short)

    if frequency is None:
        raise ValueError("지원하지 않는 FRED 주기입니다.")

    unit = required_text(
        metadata.get("units"),
        50,
        "FRED 단위",
    )

    seasonal = metadata.get("seasonal_adjustment_short")

    if seasonal is not None:
        seasonal = required_text(
            seasonal,
            50,
            "계절조정 구분",
        )

    return {
        "provider": "FRED",
        "external_series_id": series_id,
        "name": (
            name
            if name is not None
            else required_text(
                metadata.get("title"),
                255,
                "FRED 지표명",
            )
        ),
        "category": category,
        "frequency": frequency,
        "unit": unit,
        "seasonal_adjustment": seasonal,
        "country_code": country_code,
    }


def to_spec(row):
    """DB 조회 결과를 SeriesSpec으로 변환한다."""
    if row is None:
        raise LookupError("등록된 FRED 지표가 없습니다.")

    return SeriesSpec(**row)


def get_series_spec(connection, series_id):
    """DB에서 FRED 지표 한 건을 조회한다."""
    series_id = normalize_series_id(series_id)

    with connection:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:
            row = repo.find_series(
                cursor,
                "FRED",
                series_id,
            )
            return to_spec(row)


def create_series(
    connection,
    client,
    series_id,
    *,
    category,
    country_code,
    name=None,
):
    """등록 요청을 검증한 뒤 DB에 저장한다."""
    # 외부 API 검증을 먼저 끝낸다.
    # DB 트랜잭션을 연 채로 HTTP 응답을 기다리지 않는다.
    record = validate_series_for_create(
        client,
        series_id,
        category=category,
        country_code=country_code,
        name=name,
    )

    try:
        with connection:
            with connection.cursor(
                cursor_factory=RealDictCursor
            ) as cursor:
                row = repo.insert_series(cursor, record)
                return to_spec(row)

    except UniqueViolation:
        raise ValueError(
            "이미 등록된 FRED 지표입니다."
        ) from None


def update_series(
    connection,
    series_id,
    *,
    name,
    category,
):
    """지표의 표시 이름과 분류를 수정한다."""
    series_id = normalize_series_id(series_id)
    name = required_text(name, 255, "표시 이름")
    category = required_text(category, 50, "분류")

    with connection:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:
            row = repo.update_series_display(
                cursor,
                "FRED",
                series_id,
                name,
                category,
            )
            return to_spec(row)


def delete_series(connection, series_id):
    """아직 관측 자료가 없는 지표 정의를 삭제한다."""
    series_id = normalize_series_id(series_id)

    with connection:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:
            row = repo.delete_unused_series(
                cursor,
                "FRED",
                series_id,
            )
            return to_spec(row)
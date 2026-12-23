import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext

from collectors.common import content_hash, to_iso
from collectors.fred.series_catalog import SeriesSpec
from utils.parsing.decimal_values import parse_decimal_value


TRANSFORMER_NAME = "fred-transformer"
TRANSFORMER_VERSION = "1.0.0"

#YYYY-MM-DD 형태의 날짜 문자열을 매칭
DATE_PATTERN = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
#정수, 소수, 과학적 표기법(지수 표기)까지 매칭
NUMBER_PATTERN = re.compile(
    r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)"
    r"(?:[eE][+-]?[0-9]+)?"
)


def parse_observation_date(value):
    """YYYY-MM-DD 문자열을 검사하고 date 객체로 반환한다."""
    if not isinstance(value, str) or not DATE_PATTERN.fullmatch(value):
        raise ValueError("FRED_DATE_INVALID")

    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError("FRED_DATE_INVALID") from None


def normalize_fred_value(raw_value):
    """원본 값 문자열을 정규화한다.

    인자:
        raw_value: FRED가 반환한 값 문자열.

    반환:
        정상 숫자는 정규화한 문자열.
        미제공 표시나 숫자가 아닌 값은 None.

    DB NUMERIC(38, 10)에 맞춰 소수점 10자리로 반올림한다.
    DB의 정수 범위를 벗어나는 숫자는 예외로 처리한다.
    """
    if not isinstance(raw_value, str):
        raise ValueError("FRED_VALUE_MUST_BE_STRING")

    text = raw_value.strip()

    if not NUMBER_PATTERN.fullmatch(text):
        return None

    try:
        number = parse_decimal_value(text)
    except ValueError:
        return None
    #Infinity, NaN등 검사
    if not number.is_finite():
        return None

    # 음수 0과 양수 0을 같은 값으로 표현한다.
    if number == 0:
        return "0"

    # NUMERIC(38, 10)은 정수 부분에 최대 28자리를 저장한다.
    if number.copy_abs() >= Decimal("1e28"):
        raise ValueError("FRED_VALUE_OUT_OF_DB_RANGE")

    try:
        # 이 블록에서만 Decimal 계산 정밀도를 지정한다.
        with localcontext() as decimal_context:
            decimal_context.prec = 38 # 유효숫자 38자리까지 계산
            scaled = number.quantize(Decimal("0.0000000001"))#소수점 아래 10자리로
    except InvalidOperation:
        raise ValueError("FRED_VALUE_OUT_OF_DB_RANGE") from None

    #-0이나 0을 0으로 통일하기 위해
    if scaled == 0:
        return "0"

    # 0.3200000000 → 0.32
    normalized = format(scaled, "f")
    return normalized.rstrip("0").rstrip(".")


def read_observation_rows(payload, spec):
    """원본 구조와 날짜를 검증하고 (관측일, 원본 값) 목록을 반환한다."""
    if spec.provider != "FRED":
        raise ValueError("FRED_PROVIDER_INVALID")

    if spec.frequency != "DAILY":
        raise ValueError("FRED_ONLY_DAILY_SUPPORTED")

    if not isinstance(payload, dict):
        raise ValueError("FRED_PAYLOAD_INVALID")

    if payload.get("series_id") != spec.external_series_id:
        raise ValueError("FRED_SERIES_MISMATCH")

    start = parse_observation_date(payload.get("observation_start"))
    end = parse_observation_date(payload.get("observation_end"))

    if start > end:
        raise ValueError("FRED_DATE_RANGE_INVALID")

    count = payload.get("count")
    page_count = payload.get("page_count")
    pages = payload.get("pages")

    if type(count) is not int or count < 0:
        raise ValueError("FRED_COUNT_INVALID")

    if (
        type(page_count) is not int
        or page_count < 1
        or not isinstance(pages, list)
        or len(pages) != page_count
    ):
        raise ValueError("FRED_PAGES_INVALID")

    rows = []
    previous_date = None

    for page in pages:
        if not isinstance(page, dict):
            raise ValueError("FRED_PAGE_INVALID")

        if (
            type(page.get("offset")) is not int
            or page["offset"] != len(rows)
            or type(page.get("count")) is not int
            or page["count"] != count
        ):
            raise ValueError("FRED_PAGE_POSITION_INVALID")

        observations = page.get("observations")

        if not isinstance(observations, list):
            raise ValueError("FRED_OBSERVATIONS_INVALID")

        for row in observations:
            if not isinstance(row, dict):
                raise ValueError("FRED_OBSERVATION_INVALID")

            observed = parse_observation_date(row.get("date"))
            raw_value = row.get("value")

            if not isinstance(raw_value, str):
                raise ValueError("FRED_VALUE_MUST_BE_STRING")

            if not start <= observed <= end:
                raise ValueError("FRED_OBSERVATION_OUTSIDE_RANGE")

            # 날짜 중복과 순서 역전을 함께 검사한다.
            if previous_date is not None and observed <= previous_date:
                raise ValueError("FRED_OBSERVATION_ORDER_INVALID")

            rows.append((observed.isoformat(), raw_value))
            previous_date = observed

    if len(rows) != count:
        raise ValueError("FRED_OBSERVATION_COUNT_MISMATCH")

    return rows


def transform_fred(
    payload: dict,
    spec: SeriesSpec,
    collected_at: datetime,
    raw_object_uri: str,
) -> dict:
    """FRED 일별 원본을 관측값과 상태 레코드로 변환한다.

    인자:
        payload: 압축 해제 후 JSON으로 읽은 원본.
        spec: DB에서 조회한 지표 정보.
        collected_at: 원본 수집 시각. 시간대가 있는 datetime.
        raw_object_uri: 원본 파일 주소.

    반환:
        macro_observation: 정상 숫자 관측값 목록.
        macro_observation_status: 미제공·비정상 값 목록.

    입력 원본은 수정하지 않는다.
    """
    if (
        not isinstance(collected_at, datetime)
        or collected_at.utcoffset() is None
    ):
        raise ValueError("FRED_COLLECTED_AT_REQUIRES_TIMEZONE")

    if not isinstance(raw_object_uri, str) or not raw_object_uri.strip():
        raise ValueError("FRED_RAW_URI_REQUIRED")

    rows = read_observation_rows(payload, spec)

    observations = []
    statuses = []

    for reference_period, raw_value in rows:
        identity = {
            "provider": "FRED",
            "external_series_id": spec.external_series_id,
            "reference_period": reference_period,
            "period_code": "D",
        }

        common = {
            **identity,
            "period_name": None,
            "footnotes": None,
            "raw_object_uri": raw_object_uri,
            "collected_at": to_iso(collected_at),
        }

        normalized_value = normalize_fred_value(raw_value)

        if normalized_value is not None:
            observations.append({
                **common,
                "release_external_id": None,
                "value": normalized_value,
                "content_hash": content_hash({
                    **identity,
                    "value": normalized_value,
                }),
            })
            continue

        if raw_value.strip() == ".":
            status = "PROVIDER_UNAVAILABLE"
            reason_code = "FRED_VALUE_UNAVAILABLE"
            reason_message = "FRED가 해당 날짜의 값을 제공하지 않았습니다."
        else:
            status = "NON_NUMERIC"
            reason_code = "FRED_NON_NUMERIC_VALUE"
            reason_message = "유효한 숫자로 변환할 수 없는 값입니다."

        statuses.append({
            **common,
            "status": status,
            "reason_code": reason_code,
            "reason_message": reason_message,
            "raw_value": raw_value,
            "content_hash": content_hash({
                **identity,
                "status": status,
                "raw_value": raw_value,
            }),
        })

    return {
        "macro_observation": observations,
        "macro_observation_status": statuses,
    }

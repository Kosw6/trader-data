"""작업 파라미터와 CLI 기본값을 KIS 조회 옵션으로 해석한다. DB 조회와 기간 조정은 별도 정책이다."""

from datetime import date, datetime, timezone


def parse_date_value(value, fallback):
    """YYYY-MM-DD 문자열을 date로 변환하고 값이 없으면 fallback을 사용한다."""
    if value in (None, ""):
        return fallback
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def read_bool(parameters, key, default):
    """pipeline_job.parameters의 boolean 옵션을 안전하게 읽는다."""
    value = parameters.get(key)
    if value is None:
        return bool(default)
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "y", "on"}
    return bool(value)


def read_float(parameters, key, default):
    """pipeline_job.parameters의 숫자 옵션을 안전하게 읽는다."""
    value = parameters.get(key)
    if value in (None, ""):
        return float(default)
    return float(value)


def read_int(parameters, key, default):
    """pipeline_job.parameters의 정수 옵션을 안전하게 읽는다."""
    value = parameters.get(key)
    if value in (None, ""):
        return int(default)
    return int(value)


def read_collection_mode(parameters):
    """수집 모드를 읽는다.

    BACKFILL은 사용자가 지정한 startDate/endDate를 그대로 요청한다.
    INCREMENTAL은 DB의 최신 price_bar 다음 날짜부터만 KIS에 요청한다.
    """
    value = parameters.get("mode") or parameters.get("collectionMode") or "BACKFILL"
    return str(value).strip().upper()


def read_price_options(parameters, cli_args):
    """Job parameters와 CLI 기본값을 합쳐 KIS 조회 옵션을 만든다."""
    today = datetime.now(timezone.utc).date()
    start_date = parse_date_value(parameters.get("startDate"), today)
    end_date = parse_date_value(parameters.get("endDate"), today)
    if end_date < start_date:
        raise ValueError(f"endDate는 startDate보다 빠를 수 없습니다: {start_date}>{end_date}")

    return {
        "start_date": start_date,
        "end_date": end_date,
        "adjusted": read_bool(parameters, "adjusted", cli_args.adjusted),
        "max_pages": read_int(parameters, "maxPages", cli_args.max_pages),
        "request_interval": read_float(parameters, "requestInterval", cli_args.request_interval),
        "source": str(parameters.get("source") or cli_args.source).strip().upper(),
        "interval": str(parameters.get("interval") or cli_args.interval).strip().upper(),
        "currency": str(parameters.get("currency") or cli_args.currency).strip().upper(),
        "collection_mode": read_collection_mode(parameters),
        "requested_start_date": start_date,
        "requested_end_date": end_date,
        "latest_bar_date": None,
    }

"""FRED Job의 입력 조건을 해석한다. HTTP, SQL, 파일 저장은 하지 않는다."""

import re
from dataclasses import dataclass
from datetime import date

from collectors.common import content_hash


JOB_TYPE = "FRED_MACRO_BACKFILL"
CONTRACT = "fred-raw-v1"
ALLOWED_PARAMETERS = {
    "startDate", "endDate", "pipelineMode", "pageSize", "maxPages",
    "source", "provider", "itemKeys",
}


class FREDJobValidationError(ValueError):
    """FRED 수집 요청의 형식이나 범위가 잘못됐음을 나타낸다."""


@dataclass(frozen=True)
class FREDJobOptions:
    """검증이 끝난 조회 기간과 페이지 제한이다."""

    start_date: str
    end_date: str
    page_size: int = 100000
    max_pages: int = 100


def parse_item_key(item_key):
    """FRED:시리즈ID 형식에서 정규 형태의 시리즈 ID를 반환한다."""
    if not isinstance(item_key, str) or not re.fullmatch(
        r"FRED:[A-Z0-9][A-Z0-9._-]{0,99}", item_key
    ):
        raise FREDJobValidationError("FRED_ITEM_KEY_INVALID")
    return item_key[5:]


def read_parameters(parameters):
    """Job 매개변수를 검증하고 FREDJobOptions로 반환한다."""
    if not isinstance(parameters, dict) or set(parameters) - ALLOWED_PARAMETERS:
        raise FREDJobValidationError("FRED_PARAMETERS_INVALID")
    if parameters.get("pipelineMode") != "COLLECT_ONLY":
        raise FREDJobValidationError("FRED_REQUIRES_COLLECT_ONLY")
    for field in ("source", "provider"):
        if field in parameters and parameters[field] != "FRED":
            raise FREDJobValidationError("FRED_PROVIDER_MISMATCH")
    dates = []
    for field in ("startDate", "endDate"):
        value = parameters.get(field)
        if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
            raise FREDJobValidationError("FRED_DATE_INVALID")
        try:
            dates.append(date.fromisoformat(value))
        except ValueError:
            raise FREDJobValidationError("FRED_DATE_INVALID") from None
    if dates[0] > dates[1]:
        raise FREDJobValidationError("FRED_DATE_RANGE_INVALID")
    page_size, max_pages = parameters.get("pageSize", 100000), parameters.get("maxPages", 100)
    if type(page_size) is not int or not 1 <= page_size <= 100000:
        raise FREDJobValidationError("FRED_PAGE_SIZE_INVALID")
    if type(max_pages) is not int or not 1 <= max_pages <= 100:
        raise FREDJobValidationError("FRED_MAX_PAGES_INVALID")
    if "itemKeys" in parameters:
        keys = parameters["itemKeys"]
        if not isinstance(keys, list) or not keys:
            raise FREDJobValidationError("FRED_ITEM_KEYS_INVALID")
        for key in keys:
            parse_item_key(key)
        if len(keys) != len(set(keys)):
            raise FREDJobValidationError("FRED_ITEM_KEYS_DUPLICATED")
    return FREDJobOptions(dates[0].isoformat(), dates[1].isoformat(), page_size, max_pages)


def parse_item(item):
    """선점한 FRED Item에서 시리즈 ID와 조회 조건을 반환한다."""
    if item.source != "FRED" or item.job_type != JOB_TYPE:
        raise FREDJobValidationError("FRED_JOB_IDENTITY_INVALID")
    if any(type(value) is not int or value < 1 for value in (item.item_id, item.job_id)):
        raise FREDJobValidationError("FRED_JOB_ID_INVALID")
    series_id = parse_item_key(item.item_key)
    options = read_parameters(item.parameters)
    if "itemKeys" in item.parameters and item.item_key not in item.parameters["itemKeys"]:
        raise FREDJobValidationError("FRED_ITEM_NOT_REQUESTED")
    return series_id, options


def contract_hash(item, series_id, options):
    """체크포인트가 같은 Item과 동일한 수집 조건의 것인지 비교할 해시를 만든다."""
    return content_hash({
        "contract": CONTRACT, "job_id": item.job_id, "item_id": item.item_id,
        "series_id": series_id, "start_date": options.start_date,
        "end_date": options.end_date, "page_size": options.page_size,
        "max_pages": options.max_pages,
    })

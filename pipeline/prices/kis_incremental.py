"""가격 기준과 기존 적재일을 바탕으로 KIS 증분 수집 범위를 결정한다. SQL 구현은 Repository에 둔다."""

from datetime import timedelta

from repositories.kis_asset_repository import load_latest_price_bar_date
from pipeline.prices.price_persistence import require_adjusted


def apply_incremental_window(connection, asset, options):
    """INCREMENTAL 모드일 때 외부 API 요청 시작일을 최신 적재일 다음 날로 좁힌다.

    기존 BACKFILL 모드는 그대로 둔다. 이렇게 해야 관리자 페이지에서
    '전체 백필'과 '최신분만 수집'을 선택적으로 실행할 수 있다.
    """
    # 조정 가격은 기업행위로 과거 값도 달라질 수 있다. 일반 가격의 최신일로
    # 요청 범위를 잘라 버리면 신규 후보 수집이 생략되므로 명시한 범위를 유지한다.
    if require_adjusted(options.get("adjusted")):
        return options
    if options["collection_mode"] not in {"INCREMENTAL", "DAILY_INCREMENTAL", "LATEST_ONLY"}:
        return options

    latest_date = load_latest_price_bar_date(
        connection,
        asset["asset_id"],
        options["source"],
        options["interval"],
    )
    options["latest_bar_date"] = latest_date
    if latest_date is None:
        return options

    next_start = latest_date + timedelta(days=1)
    if next_start > options["start_date"]:
        options["start_date"] = next_start
    return options

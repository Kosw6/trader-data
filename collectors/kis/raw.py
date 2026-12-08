"""KIS 응답 원본과 조회 조건으로 보관용 봉투를 구성하고 전달받은 저장소에 기록한다."""


def write_raw_pages(storage, asset, options, result, collected_at):
    """KIS 원본 페이지 묶음을 raw JSON으로 보존하고 source_object preview를 반환한다."""
    payload = {
        "provider": "KIS",
        "asset_id": asset["asset_id"],
        "ticker": asset["ticker"],
        "exchange": asset["exchange"],
        "provider_exchange_code": asset["provider_exchange_code"],
        "provider_symbol": asset["provider_symbol"],
        "start_date": options["start_date"].isoformat(),
        "end_date": options["end_date"].isoformat(),
        "adjusted": options["adjusted"],
        "collected_at": collected_at.isoformat(),
        "pages": result["raw_pages"],
    }
    return storage.write_raw_json(
        "KIS",
        "PRICE_BAR",
        f"{asset['asset_id']}-{asset['provider_symbol']}",
        payload,
        collected_at,
    )

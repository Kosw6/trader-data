"""KIS 작업 키 문자열을 종목 ID로 해석한다. DB·저장소·실행 정책은 다루지 않는다."""


def parse_asset_id(item_key):
    """KIS:{asset_id} item key에서 DB asset id를 추출한다."""
    prefix = "KIS:"
    if not item_key.upper().startswith(prefix):
        raise ValueError(f"KIS item_key는 {prefix} 로 시작해야 합니다: {item_key}")
    raw_value = item_key[len(prefix):].strip()
    if not raw_value.isdigit():
        raise ValueError(f"KIS item_key에는 숫자 asset_id가 필요합니다: {item_key}")
    return int(raw_value)

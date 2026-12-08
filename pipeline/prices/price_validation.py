def invalid_reasons(open_value, high, low, close, volume):
    """OHLCV 값이 어떤 불변식을 위반했는지 사람이 읽을 수 있게 분류한다."""
    reasons = []
    prices = (open_value, high, low, close)
    if any(value is None for value in prices):
        reasons.append("MISSING_PRICE")
        return tuple(reasons)
    if high < max(prices):
        reasons.append("HIGH_BELOW_PRICE")
    if low > min(prices):
        reasons.append("LOW_ABOVE_PRICE")
    if volume is not None and volume < 0:
        reasons.append("NEGATIVE_VOLUME")
    return tuple(reasons)
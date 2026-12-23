"""제공자와 무관한 숫자 입력을 Decimal로 변환한다."""

from decimal import Decimal, InvalidOperation


def parse_decimal_value(value):
    """숫자 입력에서 공백·콤마를 정리하고 Decimal로 반환한다.

    인자:
        value: 숫자 문자열 또는 문자열로 표현 가능한 숫자.
    반환:
        입력한 숫자를 표현하는 Decimal. 반올림은 하지 않는다.
    실패:
        결측 표시나 해석할 수 없는 입력은 ValueError로 전달한다.

    기존 BLS의 콤마 허용 동작을 유지한다. 유한성·범위·반올림과 같은
    제공자별 정책은 호출하는 변환기 또는 적재기가 확인한다.
    """
    text = str(value).strip().replace(",", "")
    if not text or text in {"-", ".", "N/A", "NA"}:
        raise ValueError(f"숫자로 변환할 수 없는 값입니다: {value!r}")
    try:
        return Decimal(text)
    except InvalidOperation as error:
        raise ValueError(f"숫자로 변환할 수 없는 값입니다: {value!r}") from error

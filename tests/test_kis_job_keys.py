"""함수 이동 전에 KIS 작업 키의 현재 입력·반환·예외 계약을 고정한다.

지금은 기존 워커의 함수를 검증한다. 직접 함수를 옮긴 뒤에는 아래 import를
utils.kis.job_keys로 변경하고 같은 테스트를 다시 실행한다.
DB의 종목 존재 여부는 검사하지 않으며, 외부 API도 호출하지 않는다.
"""

import unittest

from utils.kis.job_keys import parse_asset_id


class KISJobKeyTest(unittest.TestCase):
    """문자열 작업 키를 해석하는 기능만 고정 입력으로 확인한다."""

    def test_standard_key_returns_integer_asset_id(self):
        """기본 작업 키는 종목 ID를 정수로 반환한다."""
        # 준비: DB 행 대신 함수가 받는 문자열만 만든다.
        item_key = "KIS:123"

        # 실행: 실제 함수를 호출한다. 모의 객체로 함수를 대체하지 않는다.
        result = parse_asset_id(item_key)

        # 검증: 기대값과 실제 반환값, 반환 타입을 확인한다.
        self.assertEqual(123, result)
        self.assertIsInstance(result, int)

    def test_lowercase_prefix_is_accepted(self):
        """현재 허용하는 소문자 접두사를 함수 이동 후에도 허용한다."""
        self.assertEqual(123, parse_asset_id("kis:123"))

    def test_whitespace_around_id_is_accepted(self):
        """접두사 뒤 ID의 앞뒤 공백은 현재와 같이 허용한다."""
        self.assertEqual(123, parse_asset_id("KIS: 123 "))

    def test_leading_zeroes_are_parsed_as_integer(self):
        """숫자의 앞자리 0은 정수 변환 과정에서 제거된다."""
        self.assertEqual(123, parse_asset_id("KIS:00123"))

    def test_zero_is_preserved_without_database_validation(self):
        """현재 파서는 0을 허용하며 실제 종목 존재 검증은 담당하지 않는다."""
        self.assertEqual(0, parse_asset_id("KIS:0"))

    def test_other_provider_prefix_is_rejected(self):
        """SEC 작업 키는 KIS 작업 키로 해석하지 않는다."""
        with self.assertRaises(ValueError):
            parse_asset_id("SEC:123")

    def test_nonnumeric_id_is_rejected(self):
        """숫자가 아닌 ID는 ValueError를 발생시킨다."""
        with self.assertRaises(ValueError):
            parse_asset_id("KIS:abc")

    def test_empty_id_is_rejected(self):
        """접두사만 있는 입력은 유효한 종목 ID가 아니다."""
        with self.assertRaises(ValueError):
            parse_asset_id("KIS:")

    def test_whitespace_only_id_is_rejected(self):
        """ID 자리에 공백만 있는 입력도 거절한다."""
        with self.assertRaises(ValueError):
            parse_asset_id("KIS:   ")

    def test_negative_id_is_rejected(self):
        """현재 작업 키 문법은 음수 ID를 허용하지 않는다."""
        with self.assertRaises(ValueError):
            parse_asset_id("KIS:-1")

    def test_decimal_id_is_rejected(self):
        """종목 ID 자리에 소수점이 있는 입력을 거절한다."""
        with self.assertRaises(ValueError):
            parse_asset_id("KIS:12.3")

    def test_whitespace_before_prefix_is_rejected(self):
        """ID 주변 공백 허용과 접두사 앞 공백 거절을 구분한다."""
        with self.assertRaises(ValueError):
            parse_asset_id(" KIS:123")


if __name__ == "__main__":
    unittest.main()

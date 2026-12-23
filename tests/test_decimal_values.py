"""공통 Decimal 변환과 BLS·FRED의 재사용 경로를 외부 서버 없이 검사한다."""

import unittest
from decimal import Decimal
from unittest.mock import MagicMock

from backfills.bls_macro import backfill as bls
from transformers.macro import fred_transformer as fred
from utils.parsing.decimal_values import parse_decimal_value


class DecimalValueTest(unittest.TestCase):
    def test_parses_numeric_strings_exactly(self):
        """부호·공백·콤마·지수 표기를 기존 BLS 규칙대로 처리한다."""
        for text, expected in (
            ("0.32", "0.32"), (" -0.10 ", "-0.10"),
            ("1,234.50", "1234.50"), ("3.2e-1", "0.32"), ("0", "0"),
        ):
            with self.subTest(text=text):
                result = parse_decimal_value(text)
                self.assertIsInstance(result, Decimal)
                self.assertEqual(Decimal(expected), result)

    def test_preserves_existing_numeric_input_support(self):
        """기존에 허용한 정수와 Decimal 입력도 변환할 수 있다."""
        self.assertEqual(Decimal("123"), parse_decimal_value(123))
        self.assertEqual(Decimal("0.1234567890123"), parse_decimal_value(Decimal("0.1234567890123")))

    def test_does_not_apply_rounding_policy(self):
        """공통 파서는 10자리로 자르지 않고 원래 숫자를 그대로 해석한다."""
        self.assertEqual(Decimal("0.1234567890123"), parse_decimal_value("0.1234567890123"))

    def test_missing_values_are_rejected(self):
        """결측 표시는 적재할 숫자로 해석하지 않는다."""
        for value in ("", "   ", "-", ".", "N/A", "NA", None):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_decimal_value(value)

    def test_invalid_values_are_rejected(self):
        """해석할 수 없는 입력은 제공자에 종속되지 않는 오류로 전달한다."""
        for value in ("abc", "1.2.3", True, [], {}):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_decimal_value(value)

    def test_bls_and_fred_import_the_shared_function(self):
        """두 모듈이 별도의 구현 대신 동일한 공통 함수를 참조한다."""
        self.assertIs(parse_decimal_value, bls.parse_decimal_value)
        self.assertIs(parse_decimal_value, fred.parse_decimal_value)


class BLSDecimalBindingTest(unittest.TestCase):
    def test_observation_insert_receives_decimal(self):
        """기존 BLS 관측값 SQL이 문자열 대신 Decimal을 전달한다."""
        cursor = MagicMock()
        cursor.fetchone.return_value = (601,)
        record = {
            "provider": "BLS", "external_series_id": "CPI_FIXTURE",
            "reference_period": "2025-01", "period_code": "M01",
            "value": "1,234.50", "footnotes": None,
            "content_hash": "a" * 64, "collected_at": "2026-12-16T00:00:00+00:00",
        }

        bls.upsert_macro_observations(cursor, [record], {"CPI_FIXTURE": 101}, {})

        sql, parameters = cursor.execute.call_args.args
        self.assertIn("INSERT INTO public.macro_observation", sql)
        self.assertIsInstance(parameters[3], Decimal)
        self.assertEqual(Decimal("1234.50"), parameters[3])
        self.assertEqual("1,234.50", record["value"])

    def test_vintage_insert_receives_decimal(self):
        """기존 BLS 판본 이력의 SQL 매개변수도 Decimal로 변환한다."""
        cursor = MagicMock()
        cursor.fetchone.return_value = (701,)
        record = {
            "provider": "BLS", "external_series_id": "CPI_FIXTURE",
            "reference_period": "2025-01", "value": "-0.10",
            "available_at": "2026-12-16T00:00:00+00:00",
            "availability_source": "COLLECTED_FALLBACK",
            "collected_at": "2026-12-16T00:00:00+00:00",
            "content_hash": "b" * 64, "is_initial": False,
        }

        bls.upsert_macro_observation_vintages(
            cursor, [record], {("CPI_FIXTURE", "2025-01"): 601}, {}
        )

        sql, parameters = cursor.execute.call_args.args
        self.assertIn("INSERT INTO public.macro_observation_vintage", sql)
        self.assertIsInstance(parameters[2], Decimal)
        self.assertEqual(Decimal("-0.10"), parameters[2])


if __name__ == "__main__":
    unittest.main(verbosity=2)

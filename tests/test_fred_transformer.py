"""FRED 원본 변환기의 숫자·결측·페이지·날짜·해시 계약을 검사한다."""

import copy
import unittest
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_EVEN, localcontext

from collectors.common import content_hash
from tests.fred_job_fixtures import OfflineFREDTest, SPEC
from transformers.macro.fred_transformer import (
    normalize_fred_value, parse_observation_date, transform_fred,
)


def make_payload(rows=None):
    """합성 관측값을 페이지 두 건씩으로 나눠 실제 저장 원본 형식으로 구성한다."""
    if rows is None:
        rows = [("2025-01-02", "0.320"), ("2025-01-03", "-0.100"),
                ("2025-01-06", "."), ("2025-01-07", "NaN")]
    observations = [{"date": day, "value": value} for day, value in rows]
    pages = []
    for offset in range(0, len(observations), 2):
        pages.append({"offset": offset, "count": len(observations),
                      "realtime_start": "2026-12-16", "realtime_end": "2026-12-16",
                      "observations": observations[offset:offset + 2]})
    if not pages:
        pages = [{"offset": 0, "count": 0, "observations": []}]
    return {"series_id": "T10Y2Y", "observation_start": "2025-01-01",
            "observation_end": "2025-01-31", "count": len(observations),
            "page_count": len(pages), "pages": pages}


class FREDValueNormalizationTest(OfflineFREDTest):
    def test_canonical_numeric_strings(self):
        """정수의 끝자리 0은 유지하고 불필요한 소수 0만 정리한다."""
        for raw, expected in (
            ("0.320", "0.32"), ("-0.100", "-0.1"), ("120", "120"),
            ("1000.000", "1000"), ("0.0001000", "0.0001"),
            ("+1.20", "1.2"), (" .5 ", "0.5"), ("3.2e-1", "0.32"),
            ("-0", "0"), ("0", "0"),
        ):
            with self.subTest(raw=raw):
                self.assertEqual(expected, normalize_fred_value(raw))

    def test_rounds_to_ten_decimal_places(self):
        """합의한 10자리 반올림 정책을 적용하고 초과 소수 때문에 거절하지 않는다."""
        with localcontext() as decimal_context:
            decimal_context.rounding = ROUND_HALF_EVEN
            for raw, expected in (
                ("0.12345678914", "0.1234567891"),
                ("0.12345678916", "0.1234567892"),
                ("0.12345678915", "0.1234567892"),
                ("0.12345678925", "0.1234567892"),
                ("-0.12345678916", "-0.1234567892"),
            ):
                with self.subTest(raw=raw):
                    self.assertEqual(expected, normalize_fred_value(raw))

    def test_rounding_to_zero_is_canonical_for_both_signs(self):
        """반올림 후 0이 되는 작은 양수와 음수를 동일한 문자열로 반환한다."""
        self.assertEqual("0", normalize_fred_value("0.00000000004"))
        self.assertEqual("0", normalize_fred_value("-0.00000000004"))

    def test_missing_non_numeric_and_non_finite_values_return_none(self):
        """FRED 형식에서 허용하지 않는 숫자 표기는 정상 관측값으로 만들지 않는다."""
        for raw in (".", " . ", "", "abc", "NaN", "sNaN", "Infinity", "-Infinity",
                    "1_000", "1,000", "１２.３"):
            with self.subTest(raw=raw):
                self.assertIsNone(normalize_fred_value(raw))

    def test_non_string_values_are_schema_errors(self):
        """JSON 값의 타입이 예상과 다르면 임의 문자열로 바꾸지 않는다."""
        for raw in (None, True, 0.32, 1, Decimal("0.32")):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, "MUST_BE_STRING"):
                normalize_fred_value(raw)

    def test_values_outside_database_range_are_rejected(self):
        """정수 28자리 범위 초과와 반올림으로 범위를 넘는 숫자를 거절한다."""
        for raw in ("1e28", "-1e28", "9999999999999999999999999999.99999999996"):
            with self.subTest(raw=raw), self.assertRaisesRegex(ValueError, "OUT_OF_DB_RANGE"):
                normalize_fred_value(raw)

    def test_database_boundary_keeps_all_significant_digits(self):
        """NUMERIC(38,10)의 최대 유효 자릿수에서도 float 오차를 만들지 않는다."""
        raw = "9999999999999999999999999999.1234567891"
        self.assertEqual(raw, normalize_fred_value(raw))

    def test_decimal_context_is_local_and_not_changed_for_caller(self):
        """호출자의 정밀도가 작아도 정확히 처리하고 그 설정을 바꾸지 않는다."""
        with localcontext() as decimal_context:
            decimal_context.prec = 8
            self.assertEqual("123456789.123456789", normalize_fred_value("123456789.12345678904"))
            self.assertEqual(8, decimal_context.prec)


class FREDTransformerTest(OfflineFREDTest):
    def setUp(self):
        super().setUp()
        self.collected_at = datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)
        self.uri = "file:///fixture/fred.json.gz"

    def transform(self, payload=None, **overrides):
        arguments = dict(payload=make_payload() if payload is None else payload,
                         spec=SPEC, collected_at=self.collected_at, raw_object_uri=self.uri)
        arguments.update(overrides)
        return transform_fred(**arguments)

    def test_separates_observations_and_unavailable_statuses(self):
        """여러 페이지를 정상값·미제공·비정상값으로 구분하며 한 행도 조용히 버리지 않는다."""
        result = self.transform()
        observations = result["macro_observation"]
        statuses = result["macro_observation_status"]
        self.assertEqual(["0.32", "-0.1"], [row["value"] for row in observations])
        self.assertEqual(["PROVIDER_UNAVAILABLE", "NON_NUMERIC"], [row["status"] for row in statuses])
        self.assertEqual([".", "NaN"], [row["raw_value"] for row in statuses])
        self.assertEqual(4, len(observations) + len(statuses))

    def test_record_fields_are_compatible_with_macro_loader(self):
        """외부 시리즈 ID·일별 기간·출처·수집 시각과 해시를 반환한다."""
        result = self.transform()
        for row in result["macro_observation"] + result["macro_observation_status"]:
            self.assertEqual("FRED", row["provider"])
            self.assertEqual("T10Y2Y", row["external_series_id"])
            self.assertEqual("D", row["period_code"])
            self.assertIsNone(row["footnotes"])
            self.assertEqual(self.uri, row["raw_object_uri"])
            self.assertEqual("2026-12-16T00:00:00+00:00", row["collected_at"])
            self.assertRegex(row["content_hash"], r"^[a-f0-9]{64}$")
        self.assertIsNone(result["macro_observation"][0]["release_external_id"])
        self.assertEqual("FRED_VALUE_UNAVAILABLE", result["macro_observation_status"][0]["reason_code"])

    def test_preserves_original_payload(self):
        """값을 정규화해도 원본의 문자열·페이지·판본 정보는 수정하지 않는다."""
        payload = make_payload()
        original = copy.deepcopy(payload)
        self.transform(payload)
        self.assertEqual(original, payload)

    def test_zero_observations_return_empty_lists(self):
        self.assertEqual({"macro_observation": [], "macro_observation_status": []}, self.transform(make_payload([])))

    def test_equivalent_numbers_have_same_hash(self):
        first = self.transform(make_payload([("2025-01-02", "0.320")]))
        second = self.transform(make_payload([("2025-01-02", "3.2e-1")]))
        self.assertEqual(first["macro_observation"], second["macro_observation"])

    def test_hash_matches_declared_numeric_identity(self):
        row = self.transform()["macro_observation"][0]
        expected = content_hash({"provider": "FRED", "external_series_id": "T10Y2Y",
                                 "reference_period": "2025-01-02", "period_code": "D", "value": "0.32"})
        self.assertEqual(expected, row["content_hash"])

    def test_hash_ignores_collection_time_and_file_location(self):
        before = self.transform()
        after = self.transform(collected_at=self.collected_at + timedelta(days=1), raw_object_uri="file:///other/raw.json.gz")
        for name in before:
            self.assertEqual([row["content_hash"] for row in before[name]],
                             [row["content_hash"] for row in after[name]])

    def test_changed_value_or_period_changes_hash(self):
        baseline = self.transform(make_payload([("2025-01-02", "0.32")]))["macro_observation"][0]
        for values in ([("2025-01-02", "0.33")], [("2025-01-03", "0.32")]):
            with self.subTest(values=values):
                changed = self.transform(make_payload(values))["macro_observation"][0]
                self.assertNotEqual(baseline["content_hash"], changed["content_hash"])

    def test_serializable_output_contains_no_decimal_objects(self):
        """공통 JSON 직렬화로 기록할 수 있도록 값과 시각은 문자열로 반환한다."""
        import json
        restored = json.loads(json.dumps(self.transform(), ensure_ascii=False))
        self.assertEqual("0.32", restored["macro_observation"][0]["value"])

    def test_collected_time_is_normalized_to_utc(self):
        local = datetime(2026, 12, 16, 9, 0, tzinfo=timezone(timedelta(hours=9)))
        self.assertEqual("2026-12-16T00:00:00+00:00",
                         self.transform(collected_at=local)["macro_observation"][0]["collected_at"])

    def test_naive_or_invalid_collection_time_is_rejected(self):
        for stamp in (datetime(2026, 12, 16), "2026-12-16", None):
            with self.subTest(stamp=stamp), self.assertRaisesRegex(ValueError, "REQUIRES_TIMEZONE"):
                self.transform(collected_at=stamp)

    def test_empty_raw_uri_is_rejected(self):
        for uri in (None, "", "   "):
            with self.subTest(uri=uri), self.assertRaisesRegex(ValueError, "RAW_URI_REQUIRED"):
                self.transform(raw_object_uri=uri)

    def test_only_matching_fred_daily_series_is_supported(self):
        for spec in (replace(SPEC, provider="BLS"), replace(SPEC, frequency="MONTHLY"),
                     replace(SPEC, external_series_id="T10Y3M")):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                self.transform(spec=spec)

    def test_date_parser_requires_exact_calendar_dates(self):
        self.assertEqual(date(2024, 2, 29), parse_observation_date("2024-02-29"))
        for day in ("2025-02-29", "20250102", "2025-W01-4", "2025-1-02", None):
            with self.subTest(day=day), self.assertRaises(ValueError):
                parse_observation_date(day)

    def test_invalid_payload_counts_and_page_shapes_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "PAYLOAD_INVALID"):
            self.transform(payload=[])
        for changes in ({"count": True}, {"count": -1}, {"count": "4"}, {"page_count": False},
                        {"page_count": 3}, {"pages": None}, {"pages": []}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.transform({**make_payload(), **changes})

    def test_invalid_page_headers_and_row_containers_are_rejected(self):
        for changes in ({"offset": 1}, {"offset": False}, {"count": 5},
                        {"count": True}, {"observations": None}):
            payload = make_payload()
            payload["pages"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.transform(payload)

    def test_incomplete_collection_is_rejected(self):
        payload = make_payload()
        payload["pages"][-1]["observations"].pop()
        with self.assertRaisesRegex(ValueError, "COUNT_MISMATCH"):
            self.transform(payload)

    def test_duplicate_and_out_of_order_dates_are_rejected(self):
        for rows in ([("2025-01-02", "1"), ("2025-01-02", "2")],
                     [("2025-01-03", "1"), ("2025-01-02", "2")]):
            with self.subTest(rows=rows), self.assertRaisesRegex(ValueError, "ORDER_INVALID"):
                self.transform(make_payload(rows))

    def test_invalid_or_outside_dates_are_rejected(self):
        for day in ("2025-02-30", "2024-12-31", "2025-02-01"):
            with self.subTest(day=day), self.assertRaises(ValueError):
                self.transform(make_payload([(day, "1")]))
        payload = make_payload()
        payload["observation_start"] = "2025-02-01"
        with self.assertRaisesRegex(ValueError, "DATE_RANGE_INVALID"):
            self.transform(payload)

    def test_missing_value_and_invalid_rows_are_rejected(self):
        for row in (None, {"date": "2025-01-02"}, {"date": "2025-01-02", "value": 0.32}):
            payload = make_payload([("2025-01-02", "0.32")])
            payload["pages"][0]["observations"][0] = row
            with self.subTest(row=row), self.assertRaises(ValueError):
                self.transform(payload)


if __name__ == "__main__":
    unittest.main(verbosity=2)

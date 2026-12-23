"""FRED Job의 시리즈 키, 조회 기간, 모드, 페이지 제한을 검증한다."""
import copy
import unittest

from jobs.fred.job_contract import (
    FREDJobValidationError, contract_hash, parse_item, parse_item_key, read_parameters,
)
from tests.fred_job_fixtures import make_item


class FREDJobContractTest(unittest.TestCase):
    def test_valid_item_and_defaults(self):
        item = make_item(parameters={"pipelineMode": "COLLECT_ONLY", "startDate": "1900-01-01", "endDate": "2025-01-03"})
        series, options = parse_item(item)
        self.assertEqual("T10Y2Y", series)
        self.assertEqual(100000, options.page_size)
        self.assertEqual(100, options.max_pages)
        self.assertEqual("1900-01-01", options.start_date)

    def test_invalid_item_keys(self):
        for key in ("BLS:T10Y2Y", "fred:T10Y2Y", "FRED:t10y2y", "FRED:", " FRED:T10Y2Y", "FRED:../a", None):
            with self.subTest(key=key), self.assertRaises(FREDJobValidationError):
                parse_item_key(key)

    def test_invalid_dates_and_ranges(self):
        for values in ({"startDate": "2025-02-30"}, {"startDate": "20250102"},
                       {"startDate": "2025-W01-4"}, {"startDate": "2025-01-04"},
                       {"endDate": None}, {"startDate": "0000-01-01"}):
            with self.subTest(values=values), self.assertRaises(FREDJobValidationError):
                read_parameters({**make_item().parameters, **values})

    def test_requires_explicit_collect_only(self):
        for mode in (None, "COMBINED", "RAW_ONLY", "collect_only"):
            with self.subTest(mode=mode), self.assertRaises(FREDJobValidationError):
                read_parameters({**make_item().parameters, "pipelineMode": mode})

    def test_optional_page_limits_reject_invalid_types_and_bounds(self):
        for field, values in (("pageSize", [0, -1, 100001, True, 1.0, "2", None]),
                              ("maxPages", [0, 101, False, 1.5, None])):
            for value in values:
                with self.subTest(field=field, value=value), self.assertRaises(FREDJobValidationError):
                    read_parameters({**make_item().parameters, field: value})

    def test_unknown_parameters_and_provider_conflict_rejected(self):
        for extra in ({"api_key": "must-not-persist"}, {"provider": "BLS"}, {"source": "SEC"}):
            with self.subTest(extra=extra), self.assertRaises(FREDJobValidationError):
                read_parameters({**make_item().parameters, **extra})

    def test_job_identity_and_ids_checked(self):
        for changes in ({"source": "BLS"}, {"job_type": "FRED_OTHER"}, {"item_id": 0}, {"job_id": True}):
            with self.subTest(changes=changes), self.assertRaises(FREDJobValidationError):
                parse_item(make_item(**changes))

    def test_schedule_keys_must_include_current_item_without_duplicates(self):
        for keys in ([], None, ["FRED:T10Y3M"], ["FRED:T10Y2Y", "FRED:T10Y2Y"], ["BLS:X"]):
            with self.subTest(keys=keys), self.assertRaises(FREDJobValidationError):
                parse_item(make_item(parameters={**make_item().parameters, "itemKeys": keys}))
        item = make_item(parameters={**make_item().parameters, "itemKeys": ["FRED:T10Y2Y", "FRED:T10Y3M"], "source": "FRED"})
        self.assertEqual("T10Y2Y", parse_item(item)[0])

    def test_contract_hash_is_stable_and_binds_scope(self):
        item = make_item()
        series, options = parse_item(item)
        original = copy.deepcopy(item.parameters)
        first = contract_hash(item, series, options)
        self.assertEqual(first, contract_hash(item, series, options))
        self.assertNotEqual(first, contract_hash(make_item(item_id=3), series, options))
        changed = make_item(parameters={**item.parameters, "endDate": "2025-01-04"})
        _, other = parse_item(changed)
        self.assertNotEqual(first, contract_hash(changed, series, other))
        self.assertEqual(original, item.parameters)


if __name__ == "__main__":
    unittest.main(verbosity=2)

"""이동 전 코드에서 고정한 문자열과 SHA-256으로 기존 근거 해시의 호환성을 확인한다."""

from datetime import date
from decimal import Decimal
import unittest

from utils.serialization.evidence_hash import canonical, digest


class EvidenceHashTest(unittest.TestCase):
    def test_key_order_and_compact_separators_are_preserved(self):
        expected = '{"a":1,"b":2}'
        self.assertEqual(expected, canonical({'b': 2, 'a': 1}))
        self.assertEqual(expected, canonical({'a': 1, 'b': 2}))

    def test_simple_value_matches_pre_move_digest(self):
        self.assertEqual(
            '43258cff783fe7036d8a43033f830adfc60ec037382473548ac742b888292777',
            digest({'b': 2, 'a': 1}),
        )

    def test_decimal_and_date_keep_string_representation(self):
        value = {'value': Decimal('100.00'), 'date': date(2025, 1, 1)}
        self.assertEqual('{"date":"2025-01-01","value":"100.00"}', canonical(value))
        self.assertEqual(
            '95117e30c6be886276d9a76f639fb4b22812b2ea7c8ab22b918e30310f473ca2',
            digest(value),
        )

    def test_korean_keeps_ascii_escape_contract(self):
        self.assertEqual('{"name":"\\uc5d4\\ube44\\ub514\\uc544"}',
                         canonical({'name': '엔비디아'}))
        self.assertEqual(
            'a8081765373c52e5506a333b7ce3a9027f0e32695f451d859f503bf4da755369',
            digest({'name': '엔비디아'}),
        )

    def test_sequence_order_still_affects_digest(self):
        self.assertEqual('[2,1]', canonical([2, 1]))
        self.assertEqual(
            'af1a1fc110b6094c48582b0ef83553cb7908d7a4365424eef28e76ef6c88d630',
            digest([2, 1]),
        )
        self.assertNotEqual(digest([1, 2]), digest([2, 1]))

    def test_decimal_scale_is_not_normalized_during_move(self):
        self.assertEqual('{"value":"100.0"}', canonical({'value': Decimal('100.0')}))
        self.assertEqual(
            'f0c5a279c220512e2e0630584926342c85a2c097d23e678745d1d2fdf45a3e6a',
            digest({'value': Decimal('100.0')}),
        )
        self.assertNotEqual(digest({'value': Decimal('100.0')}),
                            digest({'value': Decimal('100.00')}))


if __name__ == '__main__':
    unittest.main()

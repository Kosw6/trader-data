"""공통 파서 이동 전의 표, 문맥, 숫자 표현을 고정해 변환 동작을 대조한다."""

from decimal import Decimal
import unittest

from utils.parsing.financial_table_parser import Tables, numeric


class FinancialTableParserTest(unittest.TestCase):
    def test_feed_populates_tables_and_contexts_without_returning_them(self):
        parser = Tables()
        result = parser.feed('<h2>In millions</h2><table><tr><th>Revenue</th>'
                             '<td> 1,234 <b>&amp;</b> sales </td></tr></table>')
        self.assertIsNone(result)
        self.assertEqual([[['Revenue', '1,234 & sales']]], parser.tables)
        self.assertEqual([' In millions'], parser.contexts)

    def test_script_and_style_do_not_enter_cells_or_context(self):
        parser = Tables()
        parser.feed('<p>Visible</p><script>SECRET</script><style>HIDDEN</style>'
                    '<table><tr><td>100</td></tr></table>')
        self.assertEqual([[['100']]], parser.tables)
        self.assertEqual([' Visible'], parser.contexts)

    def test_context_is_a_snapshot_of_last_1200_characters(self):
        parser = Tables()
        parser.feed('A' * 1500 + '<table><tr><td>inside</td></tr></table><p>AFTER</p>')
        self.assertEqual(['A' * 1200], parser.contexts)
        self.assertEqual([[['inside']]], parser.tables)

    def test_nested_table_close_order_and_context_are_preserved(self):
        parser = Tables()
        parser.feed('<p>Before</p><table><tr><td>outer<table><tr><td>inner</td>'
                    '</tr></table>tail</td></tr></table>')
        self.assertEqual([[['inner']], [['outertail']]], parser.tables)
        self.assertEqual([' Before outer', ' Before'], parser.contexts)

    def test_numeric_accepts_currency_commas_parentheses_and_unicode_minus(self):
        for text, expected in [('  $1,234.50  ', '1234.50'), ('(1,234.50)', '-1234.50'),
                               ('−12', '-12'), ('100', '100'), ('0', '0')]:
            with self.subTest(text=text):
                result = numeric(text)
                self.assertIsInstance(result, Decimal)
                self.assertEqual(Decimal(expected), result)

    def test_numeric_returns_none_for_unsupported_cells(self):
        for text in ['', '—', '-', 'Revenue', '12%', '1e3', 'NaN', '12.3.4']:
            with self.subTest(text=text):
                self.assertIsNone(numeric(text))

    def test_numeric_keeps_decimal_scale_and_does_not_apply_table_units(self):
        self.assertEqual('3.1400', str(numeric('3.1400')))
        self.assertEqual(Decimal('100'), numeric('100'))
        self.assertIsNone(numeric('100 million'))


if __name__ == '__main__':
    unittest.main()

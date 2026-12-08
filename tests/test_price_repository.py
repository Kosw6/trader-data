"""가격 저장과 품질 이슈 갱신의 연결을 실제 DB 없이 검증한다."""

import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from repositories.price_repository import upsert_price_bars
from tests.test_price_persistence import price_row


class PriceRepositoryTest(unittest.TestCase):
    def test_empty_rows_return_expected_type_without_database_access(self):
        """빈 입력은 건수·목록 계약을 지키며 DB에 접근하지 않는다."""
        connection = MagicMock()
        self.assertEqual(0, upsert_price_bars(connection, [], 'KIS', '1D', 'USD'))
        self.assertEqual([], upsert_price_bars(
            connection, [], 'KIS', '1D', 'USD', return_records=True))
        connection.cursor.assert_not_called()

    def test_price_and_quality_updates_share_cursor_and_return_records(self):
        """가격과 품질 이슈를 같은 cursor로 순서대로 갱신하고 commit은 호출자에게 맡긴다."""
        row = price_row()
        stamp = datetime(2025, 7, 28, tzinfo=timezone.utc)
        record = (100, row['asset_id'], 'KIS', '1D', stamp, row['content_hash'])
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        with patch('repositories.price_repository.execute_values',
                   side_effect=[[record], None]) as execute:
            result = upsert_price_bars(connection, [row], 'KIS', '1D', 'USD',
                                       return_records=True)
        self.assertEqual(2, execute.call_count)
        price_call, quality_call = execute.call_args_list
        self.assertIs(cursor, price_call.args[0])
        self.assertIs(cursor, quality_call.args[0])
        self.assertIn('INSERT INTO price_bar (', price_call.args[1])
        self.assertNotIn('adjusted_close =', price_call.args[1])
        self.assertIn('UPDATE price_bar_quality_issue', quality_call.args[1])
        self.assertIn("issue_status = 'RESOLVED'", quality_call.args[1])
        self.assertEqual([(row['asset_id'], 'KIS', '1D', stamp)], quality_call.args[2])
        self.assertEqual(stamp, price_call.args[2][0][3])
        self.assertEqual(100, result[0]['id'])
        self.assertEqual(stamp, result[0]['bar_time'])
        connection.commit.assert_not_called()
        connection.rollback.assert_not_called()

    def test_quality_update_failure_propagates_without_committing(self):
        """품질 갱신 실패를 숨기지 않아 호출자가 가격 저장까지 함께 롤백할 수 있다."""
        connection = MagicMock()
        with patch('repositories.price_repository.execute_values',
                   side_effect=[None, RuntimeError('quality update failed')]), \
                self.assertRaisesRegex(RuntimeError, 'quality update failed'):
            upsert_price_bars(connection, [price_row()], 'KIS', '1D', 'USD')
        connection.commit.assert_not_called()


if __name__ == '__main__':
    unittest.main()

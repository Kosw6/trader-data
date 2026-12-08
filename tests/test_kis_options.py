"""외부 API·DB 없이 KIS 옵션의 날짜·기본값·우선순위 계약을 확인한다."""
import unittest
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from utils.kis.options import read_price_options


def cli_options():
    return SimpleNamespace(adjusted=False,max_pages=100,request_interval=0.2,
                           source='KIS',interval='1D',currency='USD')


class KISOptionsTest(unittest.TestCase):
    def test_explicit_dates_preserve_requested_range(self):
        result=read_price_options({'startDate':'2025-01-01','endDate':'2025-02-01'},cli_options())
        self.assertEqual(date(2025,1,1),result['start_date'])
        self.assertEqual(date(2025,2,1),result['end_date'])
        self.assertEqual(result['start_date'],result['requested_start_date'])
        self.assertEqual(result['end_date'],result['requested_end_date'])

    def test_missing_dates_use_fixed_utc_today(self):
        fixed=datetime(2026,12,8,0,0,tzinfo=timezone.utc)
        with patch('utils.kis.options.datetime') as clock:
            clock.now.return_value=fixed
            result=read_price_options({},cli_options())
        clock.now.assert_called_once_with(timezone.utc)
        self.assertEqual(fixed.date(),result['start_date'])
        self.assertEqual(fixed.date(),result['end_date'])

    def test_reversed_range_is_rejected(self):
        with self.assertRaises(ValueError):
            read_price_options({'startDate':'2025-02-01','endDate':'2025-01-01'},cli_options())

    def test_job_values_override_cli_and_mode_alias(self):
        result=read_price_options({'maxPages':'7','requestInterval':'1.5','adjusted':'true',
                                  'mode':'incremental','collectionMode':'BACKFILL',
                                  'source':' kis ','interval':'1d','currency':'usd'},cli_options())
        self.assertEqual(7,result['max_pages'])
        self.assertEqual(1.5,result['request_interval'])
        self.assertIs(True,result['adjusted'])
        self.assertEqual('INCREMENTAL',result['collection_mode'])
        self.assertEqual(('KIS','1D','USD'),(result['source'],result['interval'],result['currency']))

    def test_cli_defaults_and_invalid_number(self):
        result=read_price_options({},cli_options())
        self.assertEqual((100,0.2,False),(result['max_pages'],result['request_interval'],result['adjusted']))
        with self.assertRaises(ValueError):
            read_price_options({'maxPages':'not-a-number'},cli_options())


if __name__=='__main__':
    unittest.main()

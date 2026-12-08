"""분리한 모듈의 의존성과 원본·경로·증분 계약을 DB·외부 요청 없이 확인한다."""
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

from collectors.kis.raw import write_raw_pages
from pipeline.prices.kis_incremental import apply_incremental_window
from repositories.kis_asset_repository import load_asset
from storage.factory import build_storage


class KISModuleBoundaryTest(unittest.TestCase):
    def test_adjusted_request_keeps_range_without_query(self):
        options={'adjusted':True,'collection_mode':'INCREMENTAL'}
        with patch('pipeline.prices.kis_incremental.load_latest_price_bar_date') as latest:
            self.assertIs(options,apply_incremental_window(None,{'asset_id':1},options))
        latest.assert_not_called()

    def test_incremental_range_uses_day_after_latest_and_keeps_requested(self):
        options={'adjusted':False,'collection_mode':'INCREMENTAL','source':'KIS','interval':'1D',
                 'start_date':date(2025,1,1),'requested_start_date':date(2025,1,1)}
        with patch('pipeline.prices.kis_incremental.load_latest_price_bar_date',return_value=date(2025,1,5)) as latest:
            result=apply_incremental_window(None,{'asset_id':1},options)
        latest.assert_called_once_with(None,1,'KIS','1D')
        self.assertEqual(date(2025,1,6),result['start_date'])
        self.assertEqual(date(2025,1,1),result['requested_start_date'])

    def test_incremental_does_not_move_explicit_later_start_backwards(self):
        options={'adjusted':False,'collection_mode':'INCREMENTAL','source':'KIS','interval':'1D','start_date':date(2025,2,1)}
        with patch('pipeline.prices.kis_incremental.load_latest_price_bar_date',return_value=date(2025,1,5)):
            result=apply_incremental_window(None,{'asset_id':1},options)
        self.assertEqual(date(2025,2,1),result['start_date'])

    def test_factory_preserves_job_item_root_without_writing(self):
        with tempfile.TemporaryDirectory() as folder,patch.dict('os.environ',{'RAW_STORAGE_BACKEND':'LOCAL','RAW_STORAGE_BASE_URI':''}):
            first=build_storage(folder,SimpleNamespace(job_id=10,item_id=20))
            second=build_storage(folder,SimpleNamespace(job_id=10,item_id=21))
            self.assertEqual(Path(folder)/'job-10'/'item-20',first.root)
            self.assertEqual(first.root/'raw',first.raw_root)
            self.assertEqual(first.root/'tables',first.table_root)
            self.assertEqual(20,first.pipeline_job_item_id)
            self.assertNotEqual(first.root,second.root)
            self.assertFalse(first.root.exists())

    def test_raw_writer_preserves_pages_and_price_basis(self):
        storage=Mock()
        storage.write_raw_json.return_value={'object_uri':'file:///fixture'}
        asset={'asset_id':1,'ticker':'TEST','exchange':'NASDAQ','provider_exchange_code':'NAS','provider_symbol':'TEST'}
        options={'start_date':date(2025,1,1),'end_date':date(2025,1,2),'adjusted':True}
        pages=[{'output2':[{'provider':'unchanged'}]}]
        collected=datetime(2025,1,3,tzinfo=timezone.utc)
        result=write_raw_pages(storage,asset,options,{'raw_pages':pages},collected)
        args=storage.write_raw_json.call_args.args
        self.assertEqual(('KIS','PRICE_BAR','1-TEST'),args[:3])
        self.assertIs(pages,args[3]['pages'])
        self.assertIs(True,args[3]['adjusted'])
        self.assertEqual('2025-01-01',args[3]['start_date'])
        self.assertEqual({'object_uri':'file:///fixture'},result)

    def test_asset_repository_uses_given_connection_and_bound_id(self):
        connection=MagicMock()
        cursor=connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value=None
        self.assertIsNone(load_asset(connection,123))
        query,params=cursor.execute.call_args.args
        self.assertEqual((123,),params)
        self.assertIn('aps.is_current = TRUE',query)
        connection.commit.assert_not_called()


if __name__=='__main__':
    unittest.main()

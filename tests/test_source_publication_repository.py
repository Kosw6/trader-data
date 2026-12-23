"""작업 ID 충돌, 원본 게시의 멱등성·상충과 스키마 경계를 외부 연결 없이 검증한다."""
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from repositories.data_schema import data_table
from repositories.source_publication_repository import is_published, publish_source


class SourcePublicationTest(unittest.TestCase):
    def setUp(self):
        self.env=patch.dict('os.environ',{'TRADER_DATA_DATA_SCHEMA':'public','TRADER_DATA_CONTROL_SCHEMA':'control'})
        self.env.start();self.addCleanup(self.env.stop)
        self.connection=MagicMock()
        self.cursor=self.connection.cursor.return_value.__enter__.return_value
        self.source=dict(id=22,provider='FRED',data_type='MACRO_OBSERVATION',external_id='T10Y2Y-2025-01-02-2025-01-08',
            storage_backend='S3',storage_key='raw/one.json.gz',object_uri='s3://fixture/raw/one.json.gz',
            object_size=318,content_hash='a'*64,collected_at=datetime(2026,12,17,tzinfo=timezone.utc),job_id=18,pipeline_job_item_id=24)

    def test_distinct_source_id_and_no_cross_schema_job_fk(self):
        self.cursor.fetchone.side_effect=[(32700,),(32700,18,24)]
        result=publish_source(self.connection,self.source)
        self.assertEqual(32700,result['id'])
        self.assertIsNone(result['job_id']);self.assertIsNone(result['pipeline_job_item_id'])
        self.assertEqual(22,self.source['id'])
        self.assertIn('NULL,\'PROCESSED\'',self.cursor.execute.call_args_list[0].args[0])
        self.assertIn('public.source_object_origin',self.cursor.execute.call_args_list[1].args[0])
        self.connection.commit.assert_not_called()

    def test_replay_reuses_same_public_source(self):
        fields=('provider','data_type','external_id','storage_backend','storage_key','object_uri','object_size','content_hash','collected_at')
        self.cursor.fetchone.side_effect=[None,(32700,*(self.source[k] for k in fields)),(32700,18,24)]
        self.assertEqual(32700,publish_source(self.connection,self.source)['id'])

    def test_changed_source_is_rejected(self):
        self.cursor.fetchone.side_effect=[None,(32700,'WRONG')]
        with self.assertRaisesRegex(ValueError,'SOURCE_PUBLICATION_CONFLICT'):
            publish_source(self.connection,self.source)

    def test_changed_origin_is_rejected(self):
        self.cursor.fetchone.side_effect=[(32700,),(32700,19,24)]
        with self.assertRaisesRegex(ValueError,'SOURCE_PUBLICATION_ORIGIN_CONFLICT'):
            publish_source(self.connection,self.source)

    def test_existing_publication_checks_source_hash_and_time(self):
        self.cursor.fetchone.return_value=(32700,)
        self.assertTrue(is_published(self.connection,self.source))
        sql,params=self.cursor.execute.call_args.args
        self.assertIn('s.content_hash=%s',sql);self.assertIn('s.collected_at=%s',sql)
        self.assertIn(self.source['content_hash'],params)

    def test_missing_publication_is_not_complete(self):
        self.cursor.fetchone.return_value=None
        self.assertFalse(is_published(self.connection,self.source))

    def test_single_schema_keeps_existing_source_identity(self):
        with patch.dict('os.environ',{'TRADER_DATA_CONTROL_SCHEMA':'public'}):
            self.assertIs(self.source,publish_source(self.connection,self.source))
            self.assertTrue(is_published(self.connection,self.source))
        self.cursor.execute.assert_not_called()

    def test_invalid_schema_cannot_be_sql(self):
        with patch.dict('os.environ',{'TRADER_DATA_DATA_SCHEMA':'public; DROP TABLE x'}):
            with self.assertRaisesRegex(ValueError,'INVALID_DATABASE_SCHEMA'):data_table('macro_series')

    def test_unknown_table_cannot_be_sql(self):
        with self.assertRaisesRegex(ValueError,'INVALID_DATA_TABLE'):data_table('users')

    def test_explicit_public_does_not_follow_control_search_path(self):
        self.assertEqual('public.macro_observation',data_table('macro_observation'))

if __name__=='__main__':unittest.main()

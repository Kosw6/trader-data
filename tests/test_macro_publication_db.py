"""비운영 전용 DB에서 control 작업과 public 데이터의 트랜잭션 경계를 검증한다.

DB 이름이 publication_test_로 시작해야 실행된다. FRED API, S3와 Kafka는 사용하지 않는다.
"""
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import psycopg2
from psycopg2.extras import Json

from collectors.common import LocalPipelineStorage
from jobs.fred import fred_macro_etl_worker as worker
from repositories.fred_job_repository import bind_source_to_item
from repositories.raw_repository import load_source_object, upsert_collected_source_object
from tests.test_fred_transformer import make_payload


@unittest.skipUnless(os.getenv('PUBLICATION_TEST_DSN'), '별도 publication_test_ DB가 필요합니다.')
class MacroPublicationDatabaseTest(unittest.TestCase):
    def setUp(self):
        self.db=psycopg2.connect(os.environ['PUBLICATION_TEST_DSN'])
        self.data_schema=os.getenv('PUBLICATION_TEST_DATA_SCHEMA','public')
        if self.data_schema not in {'public','source_local'}:raise RuntimeError('잘못된 테스트 스키마')
        self.addCleanup(self.db.close)
        with self.db, self.db.cursor() as c:
            c.execute('SELECT current_database()')
            if not c.fetchone()[0].startswith('publication_test_'):
                raise RuntimeError('전용 테스트 DB만 허용합니다.')
            c.execute('SET search_path=control,public')
            c.execute(f'TRUNCATE public.source_object_origin, {self.data_schema}.macro_series, {self.data_schema}.source_object, public.pipeline_job, '
                       'control.macro_series, control.pipeline_job, control.source_object, control.processed_event CASCADE')
            for schema,ident in [('public',101),('control',201)]:
                c.execute(f"INSERT INTO {schema}.macro_series (id,provider,external_series_id,name,category,frequency,unit,country_code) "
                          "VALUES (%s,'FRED','T10Y2Y','금리차','SPREAD','DAILY','Percent','US')", (ident,))
        self.env=patch.dict(os.environ,{'TRADER_DATA_DATA_SCHEMA':self.data_schema,'TRADER_DATA_CONTROL_SCHEMA':'control','TRADER_DATA_METADATA_SCHEMA':'public',
                'RAW_STORAGE_BACKEND':'LOCAL','RAW_STORAGE_COMPRESSION':'gzip','RAW_STORAGE_BASE_URI':''})
        self.env.start();self.addCleanup(self.env.stop)
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.stamp=datetime(2026,12,17,tzinfo=timezone.utc)
        block=patch('requests.sessions.Session.request',side_effect=AssertionError('외부 HTTP 금지'))
        block.start();self.addCleanup(block.stop)

    def source(self, rows=None, stamp=None):
        payload=make_payload(rows)
        params={'pipelineMode':'COLLECT_ONLY','startDate':payload['observation_start'],'endDate':payload['observation_end']}
        with self.db, self.db.cursor() as c:
            c.execute("INSERT INTO control.pipeline_job (job_type,source,status,requested_by,idempotency_key,parameters) "
                      "VALUES ('FRED_MACRO_BACKFILL','FRED','SUCCESS','TEST',%s,%s) RETURNING id", (uuid4().hex,Json(params)))
            job=c.fetchone()[0]
            c.execute("INSERT INTO control.pipeline_job_item (job_id,item_key,status) VALUES (%s,'FRED:T10Y2Y','COLLECTED') RETURNING id",(job,))
            item=c.fetchone()[0]
            raw=LocalPipelineStorage(Path(self.temp.name),pipeline_job_item_id=item).write_raw_json(
                'FRED','MACRO_OBSERVATION',f"T10Y2Y-{payload['observation_start']}-{payload['observation_end']}",payload,stamp or self.stamp)
            ident=upsert_collected_source_object(c,bind_source_to_item(raw,SimpleNamespace(item_id=item)))
        return load_source_object(self.db,ident)

    def scalar(self,query,params=()):
        with self.db, self.db.cursor() as c:
            c.execute(query,params);return c.fetchone()[0]

    def test_public_values_control_checkpoint_and_distinct_catalog_ids(self):
        source=self.source()
        result=worker.process_source_object(self.db,source['id'])
        self.assertEqual(2,self.scalar('SELECT count(*) FROM public.macro_observation'))
        self.assertEqual(0,self.scalar('SELECT count(*) FROM control.macro_observation'))
        self.assertEqual(101,self.scalar('SELECT min(series_id) FROM public.macro_observation'))
        self.assertEqual(6,self.scalar('SELECT count(*) FROM public.record_lineage'))
        self.assertEqual(2,self.scalar('SELECT count(*) FROM public.macro_observation_status'))
        self.assertEqual(self.data_schema,result['data_schema'])
        self.assertEqual(1,self.scalar("SELECT count(*) FROM control.pipeline_job_item WHERE checkpoint->'etl'->>'data_schema'=%s",(self.data_schema,)))

    def test_original_job_id_does_not_bind_to_public_job(self):
        source=self.source()
        with self.db,self.db.cursor() as c:
            c.execute("INSERT INTO public.pipeline_job (id,job_type,source,status,requested_by,idempotency_key,parameters) "
                      "VALUES (%s,'FRED_MACRO_BACKFILL','FRED','SUCCESS','OTHER','unrelated','{}')",(source['job_id'],))
        worker.process_source_object(self.db,source['id'])
        self.assertIsNone(self.scalar('SELECT pipeline_job_item_id FROM public.source_object'))
        self.assertEqual(0,self.scalar('SELECT count(*) FROM public.record_lineage WHERE pipeline_job_id IS NOT NULL'))
        self.assertEqual(source['job_id'],self.scalar('SELECT origin_job_id FROM public.source_object_origin'))

    def test_old_processed_control_source_is_published_once(self):
        source=self.source()
        with self.db,self.db.cursor() as c:c.execute("UPDATE control.source_object SET processing_status='PROCESSED' WHERE id=%s",(source['id'],))
        worker.process_source_object(self.db,source['id'])
        with patch.object(worker,'read_raw_payload',side_effect=AssertionError('원본 재조회 금지')):
            self.assertEqual('already_processed',worker.process_source_object(self.db,source['id'])['result'])
        self.assertEqual(1,self.scalar('SELECT count(*) FROM public.source_object_origin'))
        self.assertEqual(1,self.scalar('SELECT count(*) FROM public.source_object'))

    def test_failure_rolls_back_both_schemas(self):
        source=self.source()
        original=worker.mark_source_object_status
        def mark(db,ident,status,**kwargs):
            if status=='PROCESSED':raise RuntimeError('주입한 중단')
            return original(db,ident,status,**kwargs)
        with patch.object(worker,'mark_source_object_status',side_effect=mark):
            with self.assertRaisesRegex(RuntimeError,'주입한 중단'):worker.process_source_object(self.db,source['id'])
        self.assertEqual(0,self.scalar('SELECT count(*) FROM public.source_object'))
        self.assertEqual(0,self.scalar('SELECT count(*) FROM public.macro_observation'))
        self.assertEqual(0,self.scalar('SELECT count(*) FROM public.source_object_origin'))
        self.assertEqual('COLLECTED',self.scalar('SELECT processing_status FROM control.source_object'))

    def test_delayed_source_keeps_latest_value_and_adds_vintage(self):
        first=self.source([('2025-01-02','0.50')])
        worker.process_source_object(self.db,first['id'])
        older=self.source([('2025-01-02','0.32')],self.stamp-timedelta(days=1))
        worker.process_source_object(self.db,older['id'])
        self.assertEqual('0.5000000000',str(self.scalar('SELECT value FROM public.macro_observation')))
        self.assertEqual(2,self.scalar('SELECT count(*) FROM public.macro_observation_vintage'))

    def test_same_time_conflict_rolls_back_new_public_source(self):
        first=self.source([('2025-01-02','0.50')]);worker.process_source_object(self.db,first['id'])
        other=self.source([('2025-01-02','0.32')])
        with self.assertRaisesRegex(ValueError,'SAME_COLLECTION_TIME_CONFLICT'):worker.process_source_object(self.db,other['id'])
        self.assertEqual(1,self.scalar('SELECT count(*) FROM public.source_object'))
        self.assertEqual('FAILED',self.scalar('SELECT processing_status FROM control.source_object WHERE id=%s',(other['id'],)))

    def test_bls_source_keeps_operation_record_and_publishes_provenance(self):
        from backfills.bls_macro.backfill import upsert_source_object
        raw=dict(provider='BLS',data_type='TIMESERIES',external_id='fixture',storage_backend='LOCAL',
                 storage_key='fixture.json',object_uri='file:///fixture.json',object_size=10,
                 content_hash='b'*64,dedupe_key='c'*64,collected_at=self.stamp,pipeline_job_item_id=None)
        with self.db,self.db.cursor() as c:published=upsert_source_object(c,raw)
        self.assertEqual(1,self.scalar('SELECT count(*) FROM control.source_object'))
        self.assertEqual('BLS',self.scalar('SELECT provider FROM public.source_object WHERE id=%s',(published,)))
        self.assertEqual(published,self.scalar('SELECT source_object_id FROM public.source_object_origin'))

if __name__=='__main__':unittest.main()

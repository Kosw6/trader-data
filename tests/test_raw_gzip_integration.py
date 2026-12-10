"""압축 저장부터 ETL, 영속 복구, 뉴스 재개 읽기까지 외부 서버 없이 확인한다."""
import gzip
import hashlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from collectors.common import LocalPipelineStorage, content_hash
from pipeline.readers.raw_reader import load_raw
from pipeline.recovery.durable_raw import verify_files
from pipeline.recovery.durable_requests import CoordinationError
from repositories.news_repository import read_verified_raw
from repositories.raw_repository import read_raw_payload
from storage import s3
from storage.raw_codec import decode_raw, encode_raw, GzipError
from workers.etl.kis_price_etl_worker import (
    read_raw_payload as read_kis_payload, bars_from_raw_payload,
)
from repositories.raw_repository import upsert_collected_source_object
from workers.collection.kis_price_collector import upsert_collected_source_object as register_kis
from workers.combined.kis_price_worker import upsert_source_object as register_combined


class FakeS3:
    """요청, 응답 바이트와 해시만 보존하며 AWS에 연결하지 않는다."""
    def __init__(self):
        self.objects = {}

    def put_object(self, **args):
        self.objects[args['Bucket'], args['Key']] = args

    def get_object(self, Bucket, Key):
        obj = self.objects[Bucket, Key]
        return {'ContentLength': len(obj['Body']), 'Body': io.BytesIO(obj['Body']),
                'Metadata': obj['Metadata']}


class Cursor:
    """load_raw가 기대하는 계약과 원본 메타데이터를 순서대로 제공한다."""
    def __init__(self, source):
        self.source = source
        self.rows = iter([
            ([{'id': 7, 'size': source['object_size'], 'hash': source['content_hash']}], {'v': 1}),
            (source['object_uri'], source['object_size'], source['content_hash'],
             source['provider'], source['data_type']),
        ])

    def execute(self, *args):
        pass

    def fetchone(self):
        return next(self.rows)


class RawGzipIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.env = patch.dict(os.environ, {'RAW_STORAGE_BACKEND': 'LOCAL',
            'RAW_STORAGE_BASE_URI': '', 'RAW_STORAGE_COMPRESSION': 'gzip'})
        self.env.start()
        self.addCleanup(self.env.stop)
        self.now = datetime.now(timezone.utc)

    def write_json(self, payload, provider='KIS'):
        return LocalPipelineStorage(self.root).write_raw_json(
            provider, 'PRICE_BAR', 'fixture.with.dots', payload, self.now)

    def test_new_json_readable_by_both_etl_readers_with_original_hash(self):
        payload = {'pages': [], '한글': '원본 값'}
        source = self.write_json(payload)
        self.assertTrue(source['object_uri'].endswith('.json.gz'))
        self.assertEqual(content_hash(payload), source['content_hash'])
        self.assertEqual(payload, read_raw_payload(source))
        self.assertEqual(payload, read_kis_payload(source))
        raw = next(self.root.rglob('*.json.gz')).read_bytes()
        self.assertEqual(len(raw), source['object_size'])

    def test_legacy_json_and_gzip_can_coexist_without_conversion(self):
        payload = {'value': 42}
        with patch.dict(os.environ, {'RAW_STORAGE_COMPRESSION': 'none'}):
            old = self.write_json(payload)
        old_bytes = next(self.root.rglob('*.json')).read_bytes()
        new = self.write_json(payload)
        for source in (old, new):
            self.assertEqual(payload, read_raw_payload(source))
            self.assertEqual(payload, read_kis_payload(source))
            verify_files([source], self.root)
            self.assertEqual(payload, load_raw(Cursor(source), 'fixture', self.root)[1][0][3])
        self.assertEqual(old['dedupe_key'], new['dedupe_key'])
        self.assertEqual(old['content_hash'], new['content_hash'])
        self.assertEqual(old_bytes, next(self.root.rglob('*.json')).read_bytes())

    def test_kis_bars_equal_before_and_after_compression(self):
        payload = {'start_date': '2025-01-02', 'end_date': '2025-01-03', 'pages': [
            {'payload': {'output2': [{'xymd': '20250102', 'open': '100', 'high': '110',
             'low': '95', 'clos': '105', 'tvol': '1000'}]}}]}
        expected = bars_from_raw_payload(payload)
        self.assertTrue(expected)
        self.assertEqual(expected, bars_from_raw_payload(read_kis_payload(self.write_json(payload))))

    def test_bls_sec_json_share_the_same_storage_and_reading(self):
        for provider in ('BLS', 'SEC'):
            with self.subTest(provider=provider):
                payload = {'provider': provider, 'results': [1, 2, 3]}
                self.assertEqual(payload, read_raw_payload(self.write_json(payload, provider)))

    def test_xml_and_ics_restore_exact_original_bytes_on_news_resume(self):
        for suffix, payload in [('xml', b'<rss><title>NVDA</title></rss>'),
                                ('ics', b'BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n')]:
            with self.subTest(suffix=suffix):
                source = LocalPipelineStorage(self.root).write_raw_bytes(
                    'NEWS', 'RSS_FEED', suffix, payload, suffix, self.now)
                self.assertTrue(source['object_uri'].endswith('.' + suffix + '.gz'))
                self.assertEqual(payload, read_verified_raw(source))
                self.assertEqual(hashlib.sha256(payload).hexdigest(), source['content_hash'])

    def test_zip_is_not_compressed_again(self):
        payload = b'PK\x03\x04already-compressed-gdelt'
        source = LocalPipelineStorage(self.root).write_raw_bytes(
            'NEWS', 'GKG_SNAPSHOT', 'fixture', payload, 'zip', self.now)
        self.assertTrue(source['object_uri'].endswith('.zip'))
        self.assertEqual(payload, read_verified_raw(source))

    def test_extension_controls_reading_not_magic_or_uri_query(self):
        raw = b'{"value":42}'
        encoded = gzip.compress(raw)
        for path in ('raw.json.gz', 'S3://bucket/raw.JSON.GZ', 'C:\\data\\raw.json.gz',
                     'C:\\data#1\\raw.json.gz', 'C:/%23literal/raw.json.gz'):
            self.assertEqual(raw, decode_raw(encoded, path))
        self.assertEqual(raw, decode_raw(raw, 's3://bucket/raw.json?name=.gz'))
        for path in ('raw.json', 's3://bucket/raw.json?name=.gz'):
            with self.assertRaises(GzipError):
                decode_raw(encoded, path)
        with self.assertRaises(GzipError):
            decode_raw(raw, 'raw.json.gz')

    def test_corrupt_gzip_never_falls_back_to_plain_json(self):
        source = self.write_json({'value': 42})
        path = next(self.root.rglob('*.json.gz'))
        encoded = bytearray(path.read_bytes())
        encoded[-8] ^= 1
        path.write_bytes(encoded)
        with self.assertRaises(GzipError):
            read_kis_payload(source)
        with self.assertRaises(CoordinationError):
            verify_files([source], self.root)
        with self.assertRaises(CoordinationError):
            load_raw(Cursor(source), 'fixture', self.root)

    def test_recovery_checks_stored_size_then_decompressed_content_hash(self):
        source = self.write_json({'value': 42})
        for key, value in [('object_size', source['object_size'] + 1), ('content_hash', '0' * 64)]:
            with self.subTest(key=key):
                changed = {**source, key: value}
                with self.assertRaises(CoordinationError):
                    verify_files([changed], self.root)
                with self.assertRaises(CoordinationError):
                    load_raw(Cursor(changed), 'fixture', self.root)

    def test_limit_and_configuration_fail_before_creating_file(self):
        with patch('storage.raw_codec.MAX_DECOMPRESSED_BYTES', 4):
            with self.assertRaises(GzipError):
                self.write_json({'value': 42})
        self.assertFalse(list(self.root.rglob('*.gz')))
        with patch.dict(os.environ, {'RAW_STORAGE_COMPRESSION': 'typo'}):
            with self.assertRaises(ValueError):
                LocalPipelineStorage(self.root)
        with self.assertRaises(ValueError):
            encode_raw(b'x', 'json.gz')
        with self.assertRaises(GzipError):
            decode_raw(gzip.compress(b'12345'), 'raw.json.gz', max_output_bytes=4)

    def test_s3_preserves_compound_suffix_and_two_distinct_hash_meanings(self):
        fake = FakeS3()
        with patch.dict(os.environ, {'RAW_STORAGE_BACKEND': 'S3',
                'RAW_STORAGE_BASE_URI': 's3://fixture/raw'}), patch.object(s3, '_CLIENT', fake):
            payload = {'value': 42}
            source = self.write_json(payload)
            self.assertTrue(source['storage_key'].endswith('.json.gz'))
            self.assertEqual(source['content_hash'] + '.json.gz', source['storage_key'].split('/')[-1])
            obj = next(iter(fake.objects.values()))
            self.assertEqual(hashlib.sha256(obj['Body']).hexdigest(), obj['Metadata']['raw-sha256'])
            self.assertEqual(content_hash(payload), obj['Metadata']['content-hash'])
            self.assertNotEqual(obj['Metadata']['raw-sha256'], obj['Metadata']['content-hash'])
            self.assertEqual(payload, read_kis_payload(source))
            self.assertFalse(list(self.root.rglob('*.gz')))
            with patch.dict(os.environ, {'RAW_STORAGE_COMPRESSION': 'none'}):
                legacy = self.write_json(payload)
            self.assertTrue(legacy['object_uri'].endswith('.json'))
            self.assertEqual(payload, read_raw_payload(legacy))
            source_xml = LocalPipelineStorage(self.root).write_raw_bytes(
                'NEWS', 'RSS_FEED', 'fixture', b'<rss/>', 'xml', self.now)
            self.assertTrue(source_xml['object_uri'].endswith('.xml.gz'))
            self.assertEqual(b'<rss/>', read_verified_raw(source_xml))

    def test_registration_keeps_original_uri_size_id_and_processed_status(self):
        # 이 SQL의 INSERT/ON CONFLICT/RETURNING 부분은 SQLite에서도 실행 가능하다.
        # 아래 어댑터는 바인딩 기호만 바꾼다. PostgreSQL 통합 테스트를 대체하진 않는다.
        class CursorAdapter:
            def __init__(self, connection):
                self.cursor = connection.cursor()

            def execute(self, sql, args):
                self.cursor.execute(sql.replace('%s', '?'), args)

            def fetchone(self):
                return self.cursor.fetchone()

        with patch.dict(os.environ, {'RAW_STORAGE_COMPRESSION': 'none'}):
            old = self.write_json({'value': 42})
        new = self.write_json({'value': 42})
        fields = ('storage_backend', 'storage_key', 'object_uri', 'object_size')
        for register in (upsert_collected_source_object, register_kis, register_combined):
            with self.subTest(register=register.__module__), sqlite3.connect(':memory:') as db:
                db.execute('''CREATE TABLE source_object (
                    id INTEGER PRIMARY KEY, provider TEXT, data_type TEXT, external_id TEXT,
                    pipeline_job_item_id INTEGER, storage_backend TEXT, storage_key TEXT,
                    object_uri TEXT, object_size INTEGER, content_hash TEXT, dedupe_key TEXT UNIQUE,
                    collected_at TEXT, processing_status TEXT)''')
                cursor = CursorAdapter(db)
                first = register(cursor, old)
                db.execute("UPDATE source_object SET processing_status='PROCESSED' WHERE id=?", (first,))
                self.assertEqual(first, register(cursor, new))
                stored = db.execute('SELECT ' + ','.join(fields) + ',processing_status FROM source_object').fetchone()
                self.assertEqual(tuple(old[k] for k in fields) + ('PROCESSED',), stored)
                self.assertEqual(1, db.execute('SELECT count(*) FROM source_object').fetchone()[0])


if __name__ == '__main__':
    unittest.main()

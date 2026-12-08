"""원본 파일 URI 변환, 단일 디코딩, 경로 경계와 해시 검증을 외부 서비스 없이 확인한다."""

import json
from pathlib import Path, PurePosixPath, PureWindowsPath
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from collectors.common import content_hash
from pipeline.readers.raw_reader import load_raw
from pipeline.recovery.durable_raw import verify_files
from pipeline.recovery.durable_requests import CoordinationError
from storage.file_uri import file_uri_to_path


class FileURIPathTest(unittest.TestCase):
    def test_native_absolute_path_round_trip(self):
        """공백, 한글, %, #가 있는 실제 OS 경로를 변환해도 같은 파일을 가리킨다."""
        with tempfile.TemporaryDirectory() as folder:
            expected = Path(folder) / '원문 100%20 #.json'
            self.assertEqual(expected, file_uri_to_path(expected.as_uri()))

    def test_windows_drive_and_encoded_characters(self):
        """Linux 실행 환경에서도 Windows의 드라이브 구분과 한 번 디코딩을 검증한다."""
        with patch('storage.file_uri.Path', PureWindowsPath):
            result = file_uri_to_path('file:///C:/raw/%EB%89%B4%EC%8A%A4%20%2520.json')
        self.assertEqual(PureWindowsPath('C:/raw/뉴스 %20.json'), result)

    def test_posix_path_and_encoded_characters(self):
        """Windows 실행 환경에서도 Linux 경로와 퍼센트 보존을 검증한다."""
        with patch('storage.file_uri.Path', PurePosixPath):
            result = file_uri_to_path('file:///var/raw/%EB%89%B4%EC%8A%A4%20%2520.json')
        self.assertEqual(PurePosixPath('/var/raw/뉴스 %20.json'), result)

    def test_encoded_percent_is_not_decoded_twice(self):
        """리터럴 %2e%2e를 상위 디렉터리 ..로 다시 해석하지 않는다."""
        with patch('storage.file_uri.Path', PurePosixPath):
            self.assertEqual(PurePosixPath('/raw/%2e%2e/a.json'),
                             file_uri_to_path('file:///raw/%252e%252e/a.json'))

    def test_nonlocal_relative_and_nul_uris_are_rejected(self):
        """다른 scheme, authority, 상대 경로, NUL과 UNC 공유를 거절한다."""
        for uri in ['https://example.invalid/raw.json', 'file://server/share/raw.json',
                    'file://localhost/raw.json', 'file:relative.json',
                    'file:///raw/%00.json', 'file:////server/share/raw.json',
                    'file:///%2Fserver/share/raw.json', 'file:///%5C%5Cserver/share/raw.json']:
            with self.subTest(uri=uri), self.assertRaises(ValueError):
                file_uri_to_path(uri)

    def test_query_and_fragment_keep_previous_path_only_contract(self):
        """기존처럼 query와 fragment는 파일명으로 사용하지 않는다."""
        with patch('storage.file_uri.Path', PurePosixPath):
            self.assertEqual(PurePosixPath('/raw/a.json'),
                             file_uri_to_path('file:///raw/a.json?x=1#part'))


class RawURIIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / '원문%20 A.json'
        self.payload = {'provider': 'KIS', 'value': '정확한 원문'}
        encoded = json.dumps(self.payload, ensure_ascii=False).encode('utf-8')
        self.path.write_bytes(encoded)
        self.source = {'id': 42, 'size': len(encoded), 'hash': content_hash(self.payload)}

    def cursor(self, *, uri=None, digest=None):
        cur = MagicMock()
        cur.fetchone.side_effect = [([self.source], {'target': 'asset:123'}),
            (uri or self.path.as_uri(), self.source['size'], digest or self.source['hash'],
             'KIS', 'PRICE_BAR')]
        return cur

    def source_metadata(self):
        return {'object_uri': self.path.as_uri(), 'storage_backend': 'LOCAL',
                'object_size': self.source['size'], 'content_hash': self.source['hash']}

    def test_reader_uses_literal_percent_filename_and_preserves_locking(self):
        """이름이 비슷한 공백 파일과 혼동하지 않고 원본과 반환 계약을 유지한다."""
        (self.root / '원문  A.json').write_text('{}', encoding='utf-8')
        cur = self.cursor()
        contract, loaded = load_raw(cur, 'test-work', self.root)
        self.assertEqual({'target': 'asset:123'}, contract)
        self.assertEqual([(self.source, 'KIS', 'PRICE_BAR', self.payload)], loaded)
        self.assertIn('FOR SHARE', cur.execute.call_args_list[1].args[0])

    def test_reader_keeps_locking_false_option(self):
        cur = self.cursor()
        load_raw(cur, 'test-work', self.root, locking=False)
        self.assertNotIn('FOR SHARE', cur.execute.call_args_list[1].args[0])

    def test_durable_file_verification_accepts_literal_percent_filename(self):
        verify_files([self.source_metadata()], self.root)

    def test_both_callers_reject_outside_root_before_reading(self):
        allowed = self.root / 'allowed'
        allowed.mkdir()
        with patch('pathlib.Path.read_bytes', side_effect=AssertionError('outside read')):
            with self.assertRaisesRegex(CoordinationError, 'invalid_contract'):
                load_raw(self.cursor(), 'test-work', allowed)
            with self.assertRaisesRegex(CoordinationError, 'invalid_contract'):
                verify_files([self.source_metadata()], allowed)

    def test_both_callers_reject_remote_uri(self):
        remote = 'file://server/share/raw.json'
        with self.assertRaisesRegex(CoordinationError, 'invalid_contract'):
            load_raw(self.cursor(uri=remote), 'test-work', self.root)
        source = self.source_metadata()
        source['object_uri'] = remote
        with self.assertRaisesRegex(CoordinationError, 'invalid_contract'):
            verify_files([source], self.root)

    def test_existing_hash_mismatch_errors_are_preserved(self):
        self.path.write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(CoordinationError, 'contract_conflict'):
            load_raw(self.cursor(), 'test-work', self.root)
        with self.assertRaisesRegex(CoordinationError, 'review_required'):
            verify_files([self.source_metadata()], self.root)


if __name__ == '__main__':
    unittest.main()

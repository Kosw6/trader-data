"""저장소 factory의 경로 계약과 실제 호출자의 import를 외부 서비스 없이 검증한다."""

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from storage.factory import build_storage, build_storage_at_path


class StorageFactoryTest(unittest.TestCase):
    def setUp(self):
        """환경의 S3 설정과 무관하게 로컬 경로만 검사한다."""
        self.env = patch.dict(
            'os.environ', {'RAW_STORAGE_BACKEND': 'LOCAL', 'RAW_STORAGE_BASE_URI': ''}
        )
        self.env.start()
        self.addCleanup(self.env.stop)

    def test_job_storage_separates_items_and_sets_child_paths(self):
        """KIS·BLS 규칙은 기준 폴더 뒤에 job/item을 정확히 한 번 붙인다."""
        first = build_storage('output', SimpleNamespace(job_id=10, item_id=20))
        second = build_storage('output', SimpleNamespace(job_id=10, item_id=21))
        self.assertEqual(Path('output/job-10/item-20'), first.root)
        self.assertEqual(first.root / 'raw', first.raw_root)
        self.assertEqual(first.root / 'tables', first.table_root)
        self.assertEqual(20, first.pipeline_job_item_id)
        self.assertNotEqual(first.root, second.root)

    def test_sec_storage_keeps_already_resolved_path(self):
        """SEC 호출자는 완성된 경로를 주므로 job/item이 중복되지 않아야 한다."""
        root = Path('output/sec/job-10/item-20')
        storage = build_storage_at_path(str(root), SimpleNamespace(job_id=10, item_id=20))
        self.assertEqual(root, storage.root)
        self.assertEqual(root / 'raw', storage.raw_root)
        self.assertEqual(root / 'tables', storage.table_root)
        self.assertEqual(20, storage.pipeline_job_item_id)

    def test_sec_storage_without_item_keeps_optional_contract(self):
        """SEC의 item 생략 호출도 기존처럼 허용한다."""
        storage = build_storage_at_path('output/sec')
        self.assertEqual(Path('output/sec'), storage.root)
        self.assertIsNone(storage.pipeline_job_item_id)

    def test_construction_does_not_create_directories(self):
        """객체 생성은 경로 설정만 하며 디렉터리를 쓰지 않는다."""
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / 'not-created'
            item = SimpleNamespace(job_id=10, item_id=20)
            build_storage(root, item)
            build_storage_at_path(root, item)
            self.assertFalse(root.exists())

    def test_sec_worker_and_collector_use_factory_directly(self):
        """운영 진입 모듈을 실제 import해서 잘못된 package 경로를 발견한다."""
        from jobs.sec import sec_financial_combined_worker
        from jobs.sec import sec_financial_collector
        self.assertIs(build_storage_at_path, sec_financial_combined_worker.build_storage)
        self.assertIs(build_storage_at_path, sec_financial_collector.build_storage)

    def test_sec_backfill_args_and_factory_do_not_duplicate_job_path(self):
        """SEC의 실제 경로 준비 함수와 factory를 이어서 검증한다."""
        from jobs.sec.sec_financial_combined_worker import build_backfill_args
        item = SimpleNamespace(job_id=10, item_id=20, parameters={})
        cli = SimpleNamespace(output_dir='output/sec', include_history=False,
                              all_facts=False, request_interval=0.2)
        args = build_backfill_args(item, cli)
        storage = build_storage_at_path(args.output_dir, item)
        self.assertEqual(Path('output/sec/job-10/item-20'), storage.root)

    def test_kis_callers_keep_shared_factory(self):
        """기존 KIS 호출자의 연결도 유지한다."""
        from jobs.kis import kis_price_combined_worker
        from jobs.kis import kis_price_collector
        self.assertIs(build_storage, kis_price_combined_worker.build_storage)
        self.assertIs(build_storage, kis_price_collector.build_storage)

    def test_bls_callers_share_factory_and_preserve_path(self):
        """BLS 호출자가 공통 factory를 사용하고 기존 경로를 유지하는지 확인한다."""
        from jobs.bls import bls_macro_combined_worker
        from jobs.bls import bls_macro_collector
        item = SimpleNamespace(job_id=10, item_id=20)
        expected = build_storage('output/bls', item)
        for factory in (bls_macro_combined_worker.build_storage, bls_macro_collector.build_storage):
            self.assertIs(build_storage, factory)
            actual = factory('output/bls', item)
            self.assertEqual(expected.root, actual.root)
            self.assertEqual(expected.pipeline_job_item_id, actual.pipeline_job_item_id)


if __name__ == '__main__':
    unittest.main()

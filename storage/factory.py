"""KIS의 기본 경로에 job/item을 붙여 저장소 객체를 만든다. 실제 쓰기는 하지 않으며 SEC의 완성된 경로 계약과 구분한다."""

from pathlib import Path

from collectors.common import LocalPipelineStorage


def build_storage(root, item):
    """BLS,KIS 통합 : Job과 item 단위로 raw/table 출력 경로가 겹치지 않도록 storage를 만든다."""
    return LocalPipelineStorage(
        Path(root) / f"job-{item.job_id}" / f"item-{item.item_id}",
        pipeline_job_item_id=item.item_id,
    )

def build_storage_at_path(output_dir, item=None):
    """SEC전용 : Job item 단위로 raw/table/report 출력 경로가 겹치지 않도록 storage를 만든다."""
    return LocalPipelineStorage(
        Path(output_dir),
        pipeline_job_item_id=item.item_id if item else None,
    )

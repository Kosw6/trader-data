"""FRED Item의 원본 등록과 체크포인트를 같은 트랜잭션으로 기록한다."""

from psycopg2.extras import Json

from collectors.common import content_hash
from repositories.job_repository import refresh_job_status
from repositories.raw_repository import upsert_collected_source_object


class FREDJobStateError(RuntimeError):
    """작업 상태나 저장된 근거가 달라 자동 완료할 수 없음을 나타낸다."""


def load_checkpoint(connection, item):
    """현재 선점한 Item의 체크포인트를 읽고 조회 트랜잭션을 끝낸다."""
    with connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT i.checkpoint FROM pipeline_job_item i JOIN pipeline_job j ON j.id=i.job_id "
                "WHERE i.id = %s AND i.job_id = %s AND i.status = 'RUNNING' AND j.status = 'RUNNING'",
                (item.item_id, item.job_id),
            )
            row = cursor.fetchone()
            if row is None:
                raise FREDJobStateError("FRED_ITEM_NOT_RUNNING")
            return row[0] or {}


def bind_source_to_item(source, item):
    """원본 내용 해시는 유지하고 원본 DB 기록의 중복 키만 Item별로 구분한다."""
    if source.get("pipeline_job_item_id") != item.item_id:
        raise FREDJobStateError("FRED_SOURCE_ITEM_MISMATCH")
    if source.get("provider") != "FRED" or source.get("data_type") != "MACRO_OBSERVATION":
        raise FREDJobStateError("FRED_SOURCE_IDENTITY_INVALID")
    result = dict(source)
    result["dedupe_key"] = content_hash({
        "policy": "fred-item-source-v1", "item_id": item.item_id,
        "source_dedupe_key": source["dedupe_key"],
    })
    return result


def register_raw(connection, item, sources, checkpoint):
    """원본 기록과 재개용 체크포인트를 함께 커밋하고 체크포인트를 반환한다."""
    if len(sources) != 1:
        raise FREDJobStateError("FRED_REQUIRES_ONE_RAW_SOURCE")
    updated = dict(checkpoint)
    registered = []
    with connection:
        with connection.cursor() as cursor:
            for source in sources:
                bound = bind_source_to_item(source, item)
                source_id = upsert_collected_source_object(cursor, bound)
                registered.append({**bound, "id": source_id})
            updated.update(stage="RAW_REGISTERED", raw_sources=registered)
            cursor.execute(
                "UPDATE pipeline_job_item SET checkpoint = %s "
                "WHERE id = %s AND job_id = %s AND status = 'RUNNING' "
                "AND EXISTS (SELECT 1 FROM pipeline_job j WHERE j.id=job_id AND j.status='RUNNING') RETURNING id",
                (Json(updated), item.item_id, item.job_id),
            )
            if cursor.fetchone() is None:
                raise FREDJobStateError("FRED_ITEM_CHANGED_BEFORE_RAW_COMMIT")
    return updated


def finish_item(connection, item, status, checkpoint, *, error_code=None):
    """실행 중인 Item만 종료하고 기존 공통 함수로 부모 Job 상태를 갱신한다."""
    if status not in {"COLLECTED", "FAILED"}:
        raise ValueError("FRED_ITEM_STATUS_INVALID")
    with connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """UPDATE pipeline_job_item
                   SET status = %s, checkpoint = %s, error_code = %s,
                       error_message = %s, completed_at = CURRENT_TIMESTAMP
                   WHERE id = %s AND job_id = %s AND status = 'RUNNING'
                     AND EXISTS (SELECT 1 FROM pipeline_job j WHERE j.id=job_id AND j.status='RUNNING')
                   RETURNING job_id""",
                (status, Json(checkpoint), error_code, error_code, item.item_id, item.job_id),
            )
            if cursor.fetchone() is None:
                raise FREDJobStateError("FRED_ITEM_CHANGED_BEFORE_FINISH")
            return refresh_job_status(cursor, item.job_id)

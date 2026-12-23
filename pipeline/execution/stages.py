"""워커의 책임 경계를 명확히 기록하는 공통 실행 보조 기능이다.

초기 MVP 통합 워커는 수집과 DB 적재를 한 프로세스에서
수행한다. 같은 흐름을 이름 있는 단계로 기록해 다음과
같이 수집·ETL 책임을 분리하는 기반으로 사용한다.

1. 수집 전용 워커: 외부 API → 원본 객체
2. ETL 워커: 원본 객체 → 정규화된 DB 행
"""

from contextlib import contextmanager
from dataclasses import dataclass, field
from time import perf_counter


class PipelineMode:
    """체크포인트와 후속 Controller 정책에서 사용하는 워커 실행 방식이다."""

    COMBINED = "COMBINED_COLLECT_TRANSFORM_LOAD"
    COLLECT_ONLY = "COLLECT_ONLY"
    ETL_ONLY = "ETL_ONLY"


class PipelineStage:
    """BLS·SEC·KIS 워커가 공유하는 고정된 처리 단계 이름이다."""

    RESOLVE_TARGET = "RESOLVE_TARGET"
    COLLECT_RAW = "COLLECT_RAW"
    WRITE_RAW_PREVIEW = "WRITE_RAW_PREVIEW"
    TRANSFORM = "TRANSFORM"
    LOAD_DB = "LOAD_DB"
    COMPLETE_ITEM = "COMPLETE_ITEM"


@dataclass
class StageRecord:
    """작업 체크포인트에 보관할 처리 단계 한 번의 측정 결과다."""

    name: str
    status: str
    duration_ms: int
    metadata: dict = field(default_factory=dict)
    error: str | None = None


class PipelineRun:
    """pipeline_job_item 한 건의 단계별 처리 시간과 상태를 모은다."""

    def __init__(self, worker_name, mode=PipelineMode.COMBINED):
        self.worker_name = worker_name
        self.mode = mode
        self.records = []

    @contextmanager
    def stage(self, name, **metadata):
        """논리적인 처리 단계의 시간을 측정하고 성공·실패 메타데이터를 기록한다."""
        started = perf_counter()
        try:
            yield
        except Exception as error:
            self.records.append(
                StageRecord(
                    name=name,
                    status="FAILED",
                    duration_ms=int((perf_counter() - started) * 1000),
                    metadata=metadata,
                    error=str(error),
                )
            )
            raise
        else:
            self.records.append(
                StageRecord(
                    name=name,
                    status="SUCCESS",
                    duration_ms=int((perf_counter() - started) * 1000),
                    metadata=metadata,
                )
            )

    def checkpoint(self):
        """JSON으로 직렬화할 수 있는 파이프라인 실행 메타데이터를 반환한다."""
        return {
            "worker": self.worker_name,
            "mode": self.mode,
            "stages": [
                {
                    "name": record.name,
                    "status": record.status,
                    "duration_ms": record.duration_ms,
                    "metadata": record.metadata,
                    "error": record.error,
                }
                for record in self.records
            ],
        }

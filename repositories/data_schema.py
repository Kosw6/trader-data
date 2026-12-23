"""정제 데이터와 작업 제어의 스키마를 구분한다. 운영 데이터 기본값은 public이다."""
import os
import re


def data_schema():
    """정제 데이터 스키마 이름을 반환한다. 별도 이름은 격리 DB 테스트에서도 사용한다."""
    return _schema(os.getenv("TRADER_DATA_DATA_SCHEMA", "public"))


def control_schema():
    """원본 수집 작업의 스키마를 반환한다. 단일 스키마 개발 환경은 데이터 스키마와 같다."""
    return _schema(os.getenv("TRADER_DATA_CONTROL_SCHEMA", data_schema()))


def _schema(value):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
        raise ValueError("INVALID_DATABASE_SCHEMA")
    return value


def data_table(name):
    """허용된 데이터 테이블을 스키마까지 명시한다. 사용자 입력을 SQL 이름으로 받지 않는다."""
    if name not in {"macro_series", "macro_release", "macro_observation", "macro_observation_status",
                    "macro_observation_vintage", "source_object", "record_lineage", "source_object_origin"}:
        raise ValueError("INVALID_DATA_TABLE")
    # 운영 public의 기존 표는 조회용 뷰다. 실제 쓰기는 source_local,
    # 새 출처 연결/미제공 상태 표는 public의 실제 표를 사용한다.
    schema = (_schema(os.getenv('TRADER_DATA_METADATA_SCHEMA', data_schema()))
              if name in {'source_object_origin', 'macro_observation_status'} else data_schema())
    return f'{schema}.{name}'

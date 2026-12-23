"""FRED 정규화 값과 판본, 원본 연결을 같은 트랜잭션에 적재한다.

commit과 rollback은 ETL 실행기가 담당한다. 과거 원본을 늦게 처리해도
최신 관측값을 덮어쓰지 않으며, 기존 판본과 미제공 기록을 삭제하지 않는다.
"""

from repositories.data_schema import data_table

from collectors.common import content_hash, to_iso
from utils.parsing.decimal_values import parse_decimal_value


def write_lineage(cursor, source, table, target_id, identity, output_hash):
    """원본과 적재 레코드를 연결한다. 같은 변환기의 재실행은 연결을 중복 생성하지 않는다."""
    from transformers.macro.fred_transformer import TRANSFORMER_NAME, TRANSFORMER_VERSION

    cursor.execute(
        f"""INSERT INTO {data_table('record_lineage')} (
            source_object_id, target_table, target_record_id, target_record_key,
            pipeline_job_id, transformer_name, transformer_version, output_hash, processed_at
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_TIMESTAMP)
        ON CONFLICT (source_object_id,target_table,target_record_key,transformer_name,transformer_version)
        DO UPDATE SET target_record_id=EXCLUDED.target_record_id, output_hash=EXCLUDED.output_hash""",
        (source["id"], table, target_id, content_hash(identity), source.get("job_id"),
         TRANSFORMER_NAME, TRANSFORMER_VERSION, output_hash),
    )


def load_fred_records(connection, spec, records, source):
    """검증된 FRED 레코드를 저장하고 건수를 반환한다. 트랜잭션은 호출자가 확정한다."""
    stats = {"observations": 0, "statuses": 0, "vintages": 0, "lineage": 0}
    with connection.cursor() as cursor:
        for record in records["macro_observation"]:
            value = parse_decimal_value(record["value"])
            identity = (spec.id, record["reference_period"])
            # 동일 수집 시각의 상충 값은 처리 순서로 승자를 정하지 않는다.
            cursor.execute(f"SELECT id,content_hash,collected_at FROM {data_table('macro_observation')} "
                           "WHERE series_id=%s AND reference_period=%s", identity)
            previous = cursor.fetchone()
            if (previous and previous[2] == source["collected_at"]
                    and previous[1].strip() != record["content_hash"]):
                raise ValueError("FRED_SAME_COLLECTION_TIME_CONFLICT")
            cursor.execute(
                f"""INSERT INTO {data_table('macro_observation')} (
                    series_id,release_id,reference_period,value,period_code,footnotes,content_hash,collected_at
                ) VALUES (%s,NULL,%s,%s,'D',NULL,%s,%s)
                ON CONFLICT (series_id,reference_period) DO UPDATE SET
                    value=EXCLUDED.value,content_hash=EXCLUDED.content_hash,collected_at=EXCLUDED.collected_at
                WHERE EXCLUDED.collected_at >= macro_observation.collected_at
                RETURNING id""",
                (*identity, value, record["content_hash"], source["collected_at"]),
            )
            saved = cursor.fetchone()
            observation_id = saved[0] if saved else previous[0]
            write_lineage(cursor, source, "macro_observation", observation_id,
                          {"series": spec.external_series_id, "date": record["reference_period"]},
                          record["content_hash"])
            # 관측일이나 realtime_start를 발표일로 만들지 않는다.
            # 수집 시각별 판본을 남겨 A→B→A로 되돌아온 값도 순서대로 추적한다.
            # 같은 원본 재처리는 같은 해시이며, 과거 판본의 확인 시각을 바꾸지 않는다.
            vintage_hash = content_hash({"observation_hash": record["content_hash"],
                                         "collected_at": to_iso(source["collected_at"])})
            cursor.execute(
                f"""INSERT INTO {data_table('macro_observation_vintage')} (
                    observation_id,release_id,value,available_at,availability_source,
                    collected_at,content_hash,is_initial
                ) VALUES (%s,NULL,%s,%s,'COLLECTED_FALLBACK',%s,%s,FALSE)
                ON CONFLICT (observation_id,content_hash) DO UPDATE SET
                    available_at=LEAST(macro_observation_vintage.available_at,EXCLUDED.available_at),
                    collected_at=LEAST(macro_observation_vintage.collected_at,EXCLUDED.collected_at)
                RETURNING id""",
                (observation_id, value, source["collected_at"], source["collected_at"],
                 vintage_hash),
            )
            vintage_id = cursor.fetchone()[0]
            write_lineage(cursor, source, "macro_observation_vintage", vintage_id,
                          {"series": spec.external_series_id, "date": record["reference_period"],
                           "hash": vintage_hash}, vintage_hash)
            stats["observations"] += 1
            stats["vintages"] += 1
            stats["lineage"] += 2
        for record in records["macro_observation_status"]:
            cursor.execute(
                f"""INSERT INTO {data_table('macro_observation_status')} (
                    series_id,reference_period,period_code,period_name,status,reason_code,
                    reason_message,raw_value,footnotes,raw_object_uri,content_hash,collected_at
                ) VALUES (%s,%s,'D',NULL,%s,%s,%s,%s,NULL,%s,%s,%s)
                ON CONFLICT (series_id,reference_period,status) DO UPDATE SET
                    reason_code=EXCLUDED.reason_code,reason_message=EXCLUDED.reason_message,
                    raw_value=EXCLUDED.raw_value,raw_object_uri=EXCLUDED.raw_object_uri,
                    content_hash=EXCLUDED.content_hash,collected_at=EXCLUDED.collected_at
                WHERE EXCLUDED.collected_at >= macro_observation_status.collected_at
                RETURNING id""",
                (spec.id, record["reference_period"], record["status"], record["reason_code"],
                 record["reason_message"], record["raw_value"], source["object_uri"],
                 record["content_hash"], source["collected_at"]),
            )
            saved = cursor.fetchone()
            if saved is None:
                cursor.execute(f"SELECT id FROM {data_table('macro_observation_status')} WHERE series_id=%s "
                               "AND reference_period=%s AND status=%s",
                               (spec.id, record["reference_period"], record["status"]))
                saved = cursor.fetchone()
            write_lineage(cursor, source, "macro_observation_status", saved[0],
                          {"series": spec.external_series_id, "date": record["reference_period"],
                           "status": record["status"]}, record["content_hash"])
            stats["statuses"] += 1
            stats["lineage"] += 1
    return stats

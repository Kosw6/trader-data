"""FRED 원본 준비 이벤트를 받아 기존 매크로 테이블에 멱등하게 적재한다."""

import argparse
import json
import os
from datetime import datetime, timezone

from dotenv import load_dotenv
from psycopg2.extras import Json, RealDictCursor

from collectors.common import content_hash
from collectors.fred.series_catalog import SeriesSpec
from jobs.fred.job_contract import CONTRACT, parse_item
from repositories.db import connect_database
from repositories.data_schema import data_schema
from repositories.event_repository import record_processed_event
from repositories.fred_observation_repository import load_fred_records
from repositories.macro_series_repository import find_series
from repositories.source_publication_repository import is_published, publish_source
from repositories.raw_repository import (
    load_source_object, local_path_from_source_object, mark_source_object_status, read_raw_payload,
)
from runtime.heartbeat import WorkerHeartbeatReporter
from transformers.macro.fred_transformer import transform_fred
from utils.compression.gzip_codec import GzipError
from storage.s3 import RawStorageError


def validate_source(source, event=None):
    """제공자와 Job 범위를 확인하고 이벤트가 DB의 같은 원본을 가리키는지 대조한다."""
    from types import SimpleNamespace

    if source["provider"] != "FRED" or source["data_type"] != "MACRO_OBSERVATION":
        raise ValueError("FRED_ETL_SOURCE_INVALID")
    if source.get("pipeline_job_item_id"):
        item = SimpleNamespace(item_id=source["pipeline_job_item_id"], job_id=source["job_id"],
                               source=source["job_source"], job_type=source["job_type"],
                               item_key=source["item_key"], parameters=source["parameters"])
        series_id, options = parse_item(item)
        if source["external_id"] != f"{series_id}-{options.start_date}-{options.end_date}":
            raise ValueError("FRED_ETL_SOURCE_SCOPE_CHANGED")
    if event is None:
        return
    expected = {
        "eventType": "RAW_OBJECT_READY", "eventVersion": 1, "collectionContract": CONTRACT,
        "source": "FRED", "jobSource": source["job_source"], "jobType": source["job_type"],
        "jobId": source["job_id"], "itemId": source["pipeline_job_item_id"],
        "itemKey": source["item_key"], "sourceObjectId": source["id"],
        "dataType": source["data_type"], "externalId": source["external_id"],
        "storageBackend": source["storage_backend"], "storageKey": source["storage_key"],
        "objectUri": source["object_uri"], "objectSize": source["object_size"],
        "contentHash": source["content_hash"], "parameters": source["parameters"],
        "idempotencyKey": f"RAW_OBJECT_READY:FRED:{source['pipeline_job_item_id']}:{source['id']}",
    }
    if not isinstance(event, dict) or any(
        type(event.get(key)) is not type(value) or event[key] != value
        for key, value in expected.items()
    ):
        raise ValueError("FRED_ETL_EVENT_SOURCE_MISMATCH")


def _lock_source(connection, source_object_id):
    """처리 상태를 바꾸기 전에 원본 행을 잠그고 DB의 실제 연결 정보를 읽는다."""
    with connection.cursor() as cursor:
        cursor.execute("SELECT id FROM source_object WHERE id=%s FOR UPDATE", (source_object_id,))
        if cursor.fetchone() is None:
            raise LookupError("FRED_SOURCE_NOT_FOUND")
    return load_source_object(connection, source_object_id)


def process_source_object(connection, source_object_id, args=None, *, event=None):
    """원본, 정규화 값, 판본과 연결 기록을 검증하고 한 DB 트랜잭션으로 확정한다.

    인자: connection: 전용 DB 연결, source_object_id: 원본 ID, args: 실행 옵션,
          event: Kafka 수신 시 DB 원본과 대조할 메시지.
    반환: 원본 ID, 처리 결과와 적재 건수. 실패 시 모든 적재를 롤백한다.
    """
    try:
        return _apply_source(connection, source_object_id, event)
    except (ValueError, LookupError, OSError, GzipError, RawStorageError) as error:
        # 검증된 같은 원본에만 실패 표시를 남긴다. 잘못된 이벤트로 다른 원본을 바꾸지 않는다.
        # SQL 연결/커밋 결과가 불명인 예외는 이 분기에 들어오지 않는다.
        with connection:
            try:
                source = _lock_source(connection, source_object_id)
                validate_source(source, event)
            except (ValueError, LookupError):
                source = None
            if source is not None and source["processing_status"] != "PROCESSED":
                # 본 적재 트랜잭션의 시도 횟수도 롤백됐으므로 실패 기록과 함께 보강한다.
                mark_source_object_status(connection, source_object_id, "PROCESSING")
                mark_source_object_status(connection, source_object_id, "FAILED", error_message=str(error))
        raise


def _apply_source(connection, source_object_id, event):
    """검증, 변환, 적재와 완료 상태를 원자적으로 처리하는 내부 실행 경계다."""
    with connection:
        source = _lock_source(connection, source_object_id)
        validate_source(source, event)
        if source["processing_status"] == "PROCESSED" and is_published(connection, source):
            return {"source_object_id": source_object_id, "result": "already_processed"}
        if source["storage_backend"] == "LOCAL":
            if local_path_from_source_object(source).stat().st_size != source["object_size"]:
                raise ValueError("FRED_RAW_SIZE_CHANGED")
        payload = read_raw_payload(source)
        if content_hash(payload) != source["content_hash"]:
            raise ValueError("FRED_RAW_HASH_CHANGED")
        if not isinstance(payload, dict):
            raise ValueError("FRED_PAYLOAD_INVALID")
        series_id = payload.get("series_id")
        if source["external_id"] != f"{series_id}-{payload.get('observation_start')}-{payload.get('observation_end')}":
            raise ValueError("FRED_RAW_SCOPE_CHANGED")
        if source.get("pipeline_job_item_id"):
            if series_id != source["item_key"][5:] or (
                payload.get("observation_start") != source["parameters"]["startDate"]
                or payload.get("observation_end") != source["parameters"]["endDate"]
            ):
                raise ValueError("FRED_RAW_SCOPE_CHANGED")
        with connection.cursor(cursor_factory=RealDictCursor) as cursor:
            # 같은 지표의 서로 다른 원본 적재를 직렬화해 최신 값과 판본을 보호한다.
            metadata = find_series(cursor, "FRED", series_id, lock=True)
        if metadata is None:
            raise LookupError("FRED_SERIES_NOT_REGISTERED")
        spec = SeriesSpec(**metadata)
        mark_source_object_status(connection, source_object_id, "PROCESSING")
        records = transform_fred(payload, spec, source["collected_at"], source["object_uri"])
        published_source = publish_source(connection, source)
        stats = load_fred_records(connection, spec, records, published_source)
        checkpoint = {"worker": "fred_macro_etl_worker", "mode": "ETL_ONLY",
                      "source_object_id": source_object_id, "published_source_object_id": published_source['id'],
                      "data_schema": data_schema(), "stats": stats,
                      "processed_at": datetime.now(timezone.utc).isoformat()}
        if source.get("pipeline_job_item_id"):
            with connection.cursor() as cursor:
                cursor.execute("UPDATE pipeline_job_item SET checkpoint=COALESCE(checkpoint,'{}'::jsonb) "
                               "|| jsonb_build_object('etl',%s::jsonb) WHERE id=%s",
                               (Json(checkpoint), source["pipeline_job_item_id"]))
        mark_source_object_status(connection, source_object_id, "PROCESSED")
        return checkpoint


def process_kafka_message(connection, message, args):
    """적재 커밋 후 소비 원장을 기록한다. 기록 실패는 전파하며 offset을 확정하지 않는다."""
    payload = message.value
    if not isinstance(payload, dict) or type(payload.get("sourceObjectId")) is not int or payload["sourceObjectId"] < 1:
        raise ValueError("FRED_ETL_EVENT_INVALID")
    result = process_source_object(connection, payload["sourceObjectId"], args, event=payload)
    # ETL 커밋 직후 종료됐어도 PROCESSED를 확인한 재수신이 이 원장만 보강한다.
    record_processed_event(connection, args.consumer_name, payload["idempotencyKey"],
                           message.topic, message.partition, message.offset, "SUCCESS")
    return result


def parse_args():
    """원본 한 건 실행 또는 FRED 전용 Kafka 소비 옵션을 읽는다."""
    parser = argparse.ArgumentParser(description="FRED 원본을 매크로 테이블에 적재합니다.")
    parser.add_argument("--source-object-id", type=int)
    parser.add_argument("--brokers", default=os.getenv("KAFKA_BROKERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_RAW_FRED_TOPIC") or "trader.raw.fred.ready")
    parser.add_argument("--group-id", default=os.getenv("KAFKA_RAW_FRED_GROUP_ID") or "trader-data-fred-etl")
    parser.add_argument("--consumer-name", default=os.getenv("KAFKA_RAW_FRED_CONSUMER_NAME") or "fred-macro-etl-worker")
    parser.add_argument("--max-records", type=int, default=0)
    return parser.parse_args()


def consume(connection, consumer, args, heartbeat):
    """성공한 메시지의 다음 offset만 확정한다. 예외 시 이후 메시지도 확정하지 않는다."""
    from kafka import OffsetAndMetadata, TopicPartition

    for count, message in enumerate(consumer, 1):
        heartbeat.mark_busy(processing_source_objects=1)
        process_kafka_message(connection, message, args)
        consumer.commit({TopicPartition(message.topic, message.partition):
                         OffsetAndMetadata(message.offset + 1, "")})
        heartbeat.mark_idle()
        if args.max_records and count >= args.max_records:
            break


def main():
    """전용 연결과 수동 offset 커밋 Consumer를 준비하고 종료 시 모두 닫는다."""
    from kafka import KafkaConsumer

    load_dotenv()
    args = parse_args()
    connection = connect_database()
    heartbeat = WorkerHeartbeatReporter.from_env(args.consumer_name, metadata={"module": __name__, "topic": args.topic})
    consumer = None
    failed = False
    try:
        heartbeat.start()
        if args.source_object_id:
            print(json.dumps(process_source_object(connection, args.source_object_id, args), default=str))
            return
        consumer = KafkaConsumer(args.topic, bootstrap_servers=args.brokers.split(","),
                                 group_id=args.group_id, enable_auto_commit=False,
                                 auto_offset_reset="earliest",
                                 value_deserializer=lambda value: json.loads(value.decode("utf-8")))
        consume(connection, consumer, args, heartbeat)
    except Exception:
        failed = True
        raise
    finally:
        if consumer is not None:
            consumer.close()
        heartbeat.stop(status="ERROR" if failed else "STOPPED")
        connection.close()


if __name__ == "__main__":
    main()

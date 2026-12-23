import argparse
import json
import os
from pathlib import Path

import requests
from dotenv import load_dotenv

from collectors.common import content_hash
from collectors.fred.fred_client import FREDClient, FREDClientError
from collectors.fred.fred_collector import collect_fred
from collectors.fred.series_catalog import get_series_spec
from jobs.fred.job_contract import CONTRACT, FREDJobValidationError, contract_hash, parse_item
from repositories.db import connect_database
from repositories import fred_job_repository as job_repo
from repositories.raw_repository import (
    local_path_from_source_object, read_raw_payload, report_raw_ready,
    upsert_collected_source_object,
)
from storage.factory import build_storage, build_storage_at_path


def parse_args():
    """명령줄에서 수집 조건을 읽어 Namespace 객체로 반환한다."""
    parser = argparse.ArgumentParser(
        description="FRED 관측값의 원본을 저장하고 파일 정보를 DB에 등록합니다."
    )

    parser.add_argument(
        "--series-id",
        required=True,
        help="DB에 등록된 FRED 시리즈 ID. 예: T10Y2Y",
    )
    parser.add_argument(
        "--start-date",
        required=True,
        help="조회 시작일. YYYY-MM-DD 형식",
    )
    parser.add_argument(
        "--end-date",
        required=True,
        help="조회 종료일. YYYY-MM-DD 형식",
    )
    parser.add_argument(
        "--output-dir",
        default="pipeline_output/fred",
        help="원본 파일을 저장할 로컬 경로",
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=100000,
        help="한 페이지에서 요청할 최대 건수",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=100,
        help="수집할 최대 페이지 수",
    )

    return parser.parse_args()


def register_sources(connection, sources):
    """저장된 원본 파일 정보를 DB에 등록한다.

    인자:
        connection: PostgreSQL 연결 객체.
        sources: collect_fred()가 반환한 source_object 목록.

    반환:
        DB 식별자와 원본 파일 위치를 담은 목록.

    모든 등록이 성공하면 커밋하고, 하나라도 실패하면 롤백한다.
    """
    registered = []

    with connection:
        with connection.cursor() as cursor:
            for source in sources:
                source_id = upsert_collected_source_object(
                    cursor,
                    source,
                )

                registered.append({
                    "id": source_id,
                    "object_uri": source["object_uri"],
                    "object_size": source["object_size"],
                })

    return registered


def run_once(connection, client, storage, args):
    """지표 한 건의 원본 수집과 DB 등록을 실행하고 결과를 반환한다.

    인자:
        connection: PostgreSQL 연결 객체.
        client: FRED API 클라이언트.
        storage: 공통 원본 저장소 객체.
        args: parse_args()가 반환한 실행 조건.

    반환:
        수집 상태, 조회 요약, 등록한 원본 파일 정보.
    """
    # DB에 등록된 지표만 조회한다.
    # get_series_spec()은 조회 트랜잭션을 끝내고 반환한다.
    spec = get_series_spec(
        connection,
        args.series_id,
    )

    # HTTP 요청과 파일 저장은 DB 쓰기 트랜잭션 밖에서 진행한다.
    records = collect_fred(
        client,
        storage,
        spec,
        args.start_date,
        args.end_date,
        page_size=args.page_size,
        max_pages=args.max_pages,
    )

    # 파일이 정상 저장된 뒤 그 위치와 해시 등의 정보를 DB에 등록한다.
    registered = register_sources(
        connection,
        records["source_object"],
    )

    return {
        "status": "COLLECTED",
        "summary": records["summary"],
        "source_objects": registered,
    }


def verify_checkpoint_raw(checkpoint, item, series_id, options):
    """체크포인트 원본을 다시 읽고 내용 해시·소유 Item·조회 범위를 확인한다."""
    sources = checkpoint.get("raw_sources")
    if not isinstance(sources, list) or len(sources) != 1:
        raise job_repo.FREDJobStateError("FRED_CHECKPOINT_SOURCE_INVALID")
    source = sources[0]
    if (source.get("pipeline_job_item_id") != item.item_id
            or source.get("provider") != "FRED"
            or source.get("data_type") != "MACRO_OBSERVATION"):
        raise job_repo.FREDJobStateError("FRED_CHECKPOINT_SOURCE_IDENTITY_CHANGED")
    if (source.get("storage_backend") == "LOCAL"
            and local_path_from_source_object(source).stat().st_size != source["object_size"]):
        raise job_repo.FREDJobStateError("FRED_CHECKPOINT_RAW_SIZE_CHANGED")
    payload = read_raw_payload(source)
    if (content_hash(payload) != source["content_hash"]
            or payload.get("series_id") != series_id
            or payload.get("observation_start") != options.start_date
            or payload.get("observation_end") != options.end_date):
        raise job_repo.FREDJobStateError("FRED_CHECKPOINT_RAW_CHANGED")
    if checkpoint.get("summary") != {
        key: payload[key] for key in (
            "series_id", "observation_start", "observation_end", "count", "page_count"
        )
    }:
        raise job_repo.FREDJobStateError("FRED_CHECKPOINT_SUMMARY_CHANGED")
    return source


def validate_raw_ready(event, source, item):
    """Go의 완료 보고 응답이 현재 원본·Item의 Outbox인지 확인한다."""
    expected_topic = os.getenv("KAFKA_RAW_FRED_TOPIC", "").strip() or "trader.raw.fred.ready"
    if (not isinstance(event, dict)
            or type(event.get("id")) is not int or event["id"] < 1
            or event.get("eventType") != "RAW_OBJECT_READY"
            or event.get("topic") != expected_topic
            or event.get("sourceObjectId") != source["id"]
            or event.get("jobItemId") != item.item_id):
        raise ValueError("FRED_RAW_READY_RECEIPT_INVALID")
    payload = event.get("payload")
    if (not isinstance(payload, dict) or payload.get("source") != "FRED"
            or payload.get("jobId") != item.job_id or payload.get("itemId") != item.item_id
            or payload.get("sourceObjectId") != source["id"]):
        raise ValueError("FRED_RAW_READY_RECEIPT_IDENTITY_INVALID")


def process_item(connection, item, args):
    """Consumer가 선점한 FRED Item을 원본 등록·Go 완료 보고까지 처리한다.

    인자: connection: DB 연결, item: 선점한 작업, args: 저장 경로·컨트롤러 설정.
    반환: 원본 수집 완료 또는 예상 가능한 실패를 반영한 부모 Job 상태.
    체크포인트나 SQL 상태가 불명확하면 예외를 전달해 자동 성공 처리를 막는다.
    """
    checkpoint = job_repo.load_checkpoint(connection, item)
    try:
        series_id, options = parse_item(item)
    except FREDJobValidationError as error:
        if checkpoint:
            raise job_repo.FREDJobStateError("FRED_CHECKPOINT_REQUEST_CHANGED") from None
        return job_repo.finish_item(connection, item, "FAILED", {
            "contract": CONTRACT, "stage": "INVALID_REQUEST",
        }, error_code=str(error))

    identity = contract_hash(item, series_id, options)
    if checkpoint and (checkpoint.get("contract") != CONTRACT
                       or checkpoint.get("contract_hash") != identity):
        raise job_repo.FREDJobStateError("FRED_CHECKPOINT_CONTRACT_CHANGED")
    if not checkpoint:
        checkpoint = {"contract": CONTRACT, "contract_hash": identity, "stage": "READY"}

    if not checkpoint.get("raw_sources"):
        try:
            spec = get_series_spec(connection, series_id)
        except LookupError:
            return job_repo.finish_item(connection, item, "FAILED", checkpoint,
                                        error_code="FRED_SERIES_NOT_REGISTERED")
        api_key = os.getenv("FRED_API_KEY", "").strip()
        if not api_key:
            return job_repo.finish_item(connection, item, "FAILED", checkpoint,
                                        error_code="FRED_API_KEY_REQUIRED")
        storage = build_storage(args.output_dir, item)
        client = FREDClient(api_key)
        try:
            try:
                records = collect_fred(client, storage, spec, options.start_date, options.end_date,
                                       page_size=options.page_size, max_pages=options.max_pages)
            except FREDClientError:
                return job_repo.finish_item(connection, item, "FAILED", checkpoint,
                                            error_code="FRED_COLLECTION_FAILED")
        finally:
            client.close()
        checkpoint["summary"] = records["summary"]
        checkpoint = job_repo.register_raw(connection, item, records["source_object"], checkpoint)

    # 재시도 시에도 원본을 검증한 뒤 보고한다. 새 FRED 요청으로 임의 대체하지 않는다.
    source = verify_checkpoint_raw(checkpoint, item, series_id, options)
    try:
        event = report_raw_ready(args.controller_url, args.admin_api_key, source["id"])
        validate_raw_ready(event, source, item)
    except (requests.RequestException, ValueError, TypeError, KeyError):
        return job_repo.finish_item(connection, item, "FAILED", checkpoint,
                                    error_code="FRED_RAW_READY_UNCONFIRMED")
    checkpoint.update(stage="RAW_READY", raw_ready_outbox_id=event["id"], raw_ready_topic=event["topic"])
    return job_repo.finish_item(connection, item, "COLLECTED", checkpoint)


def main():
    """설정과 객체를 준비하고 수집 완료 후 사용한 연결을 닫는다."""
    args = parse_args()

    # 이 파일 위치를 기준으로 trader-data/.env를 찾는다.
    project_root = Path(__file__).resolve().parents[2]
    load_dotenv(project_root / ".env")

    api_key = os.getenv("FRED_API_KEY", "").strip()

    if not api_key:
        raise ValueError("FRED_API_KEY가 필요합니다.")

    # 저장 방식과 압축 설정은 기존 공통 저장소가 환경변수에서 읽는다.
    storage = build_storage_at_path(args.output_dir)

    connection = connect_database()

    try:
        client = FREDClient(api_key)

        try:
            result = run_once(
                connection,
                client,
                storage,
                args,
            )
        finally:
            # 수집 실패 여부와 관계없이 HTTP 세션을 닫는다.
            client.close()
    finally:
        # 클라이언트 생성이나 수집 중 예외가 발생해도 DB 연결을 닫는다.
        connection.close()

    print(json.dumps(
        result,
        ensure_ascii=False,
        indent=2,
    ))


if __name__ == "__main__":
    main()

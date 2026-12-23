# trader-data 디렉터리와 실행 경로

## 2026-12-11, 실행 코드 위치 정리

collectors는 외부 API와 응답 수집을 담당하고, jobs는 DB 작업을 받아 원본 저장·ETL·상태 기록을 실행합니다. jobs/kis의 파일명에 collector가 있어도 collectors/kis의 API 코드와 같은 책임은 아닙니다. 이름을 전부 바꾸기보다 실행 파일을 제공자별로 묶어 찾는 경로를 단순하게 했습니다.

```text
trader-data/
├─ messaging/kafka/       # Kafka 수신, 중복 확인, offset 확정
├─ jobs/
│  ├─ dispatcher.py      # 작업 종류와 실행 모드에 맞게 분배
│  ├─ kis/               # KIS 통합 실행, 수집 전용, ETL 전용
│  ├─ bls/               # BLS 통합 실행, 수집 전용, ETL 전용
│  ├─ sec/               # SEC 통합 실행, 수집 전용, ETL 전용
│  ├─ news/              # 뉴스 수집 작업
│  ├─ recovery/          # 공용 영속 수집, 재개와 스케줄
│  └─ maintenance/       # 매핑 검토, 재무·뉴스 보완 실행
├─ collectors/           # 제공자별 외부 요청과 응답 수집
├─ runtime/heartbeat.py  # 작업 프로세스 상태 보고
├─ pipeline/             # 변환·검증·복구 정책과 단계 조립
├─ transformers/         # 제공자 응답을 정규화 record로 변환
├─ repositories/         # DB SQL, 상태·결과·계보 기록
├─ storage/              # 로컬·S3 읽기와 쓰기, factory
└─ utils/                # 파싱, 직렬화, 해시와 압축
```

처음 복기할 경로는 다음과 같습니다. BLS와 SEC도 같은 구조로 따라갑니다.

```text
Kafka 작업 메시지
  → messaging/kafka/kafka_pipeline_consumer.py : process_message()
  → jobs/dispatcher.py : dispatch_item()
  → jobs/kis/kis_price_collector.py : process_item()  [수집 전용]
    또는 jobs/kis/kis_price_combined_worker.py : process_item() [통합 실행]

수집 전용 → collectors/kis + storage → 원본 준비 이벤트
원본 준비 이벤트 → jobs/kis/kis_price_etl_worker.py
                → pipeline + transformers + repositories
```

실행 예: `python -m messaging.kafka.kafka_pipeline_consumer`, `python -m jobs.kis.kis_price_etl_worker --help`.

이번 변경은 로컬 파일 위치, import와 실행 경로 정리입니다. 기존 데이터, SQL, Kafka topic/group, 원본 저장 경로와 transformer_name은 유지했습니다. Go 컨트롤러의 기존 관리 워커 이름 4종은 새 Python 모듈로 연결합니다. 과거 DB 마이그레이션과 운영 영수증은 변경하지 않았고 운영 배포는 하지 않았습니다.

이전 경로로 작성된 코드 발췌는 당시 상태를 설명하는 기록입니다. 현재 파일을 열 때는 갱신한 소스 링크와 아래 대응표를 사용하세요.

| 이전 위치 | 현재 위치 |
|---|---|
| `workers/combined/kafka_pipeline_consumer.py` | `messaging/kafka/kafka_pipeline_consumer.py` |
| `workers/combined/kafka_dispatcher.py` | `jobs/dispatcher.py` |
| `workers/combined/dry_run_worker.py` | `jobs/dry_run_worker.py` |
| `workers/heartbeat.py` | `runtime/heartbeat.py` |
| `workers/collection/coordinated_collector.py` | `jobs/recovery/coordinated_collector.py` |
| `workers/collection/news_collector.py` | `jobs/news/news_collector.py` |
| `workers/collection/coordinated_news_collector.py` | `jobs/news/coordinated_news_collector.py` |
| `workers/etl/coordinated_consumer.py` | `messaging/kafka/coordinated_consumer.py` |
| `workers/etl/coordinated_news_consumer.py` | `messaging/kafka/coordinated_news_consumer.py` |
| `workers/README.md` | `jobs/README.md` |
| `workers/combined/kis_price_worker.py` | `jobs/kis/kis_price_combined_worker.py` |
| `workers/collection/kis_price_collector.py` | `jobs/kis/kis_price_collector.py` |
| `workers/etl/kis_price_etl_worker.py` | `jobs/kis/kis_price_etl_worker.py` |
| `workers/combined/bls_macro_worker.py` | `jobs/bls/bls_macro_combined_worker.py` |
| `workers/collection/bls_macro_collector.py` | `jobs/bls/bls_macro_collector.py` |
| `workers/etl/bls_macro_etl_worker.py` | `jobs/bls/bls_macro_etl_worker.py` |
| `workers/combined/sec_financial_worker.py` | `jobs/sec/sec_financial_combined_worker.py` |
| `workers/collection/sec_financial_collector.py` | `jobs/sec/sec_financial_collector.py` |
| `workers/etl/sec_financial_etl_worker.py` | `jobs/sec/sec_financial_etl_worker.py` |
| `workers/recovery/coordinated_recovery.py` | `jobs/recovery/coordinated_recovery.py` |
| `workers/recovery/coordinated_scheduler.py` | `jobs/recovery/coordinated_scheduler.py` |
| `workers/maintenance/bulk_reconciliation681.py` | `jobs/maintenance/bulk_reconciliation681.py` |
| `workers/maintenance/financial_mapping_worker.py` | `jobs/maintenance/financial_mapping_worker.py` |
| `workers/maintenance/news_enrichment_backfill.py` | `jobs/maintenance/news_enrichment_backfill.py` |
| `workers/maintenance/prepare_precision684.py` | `jobs/maintenance/prepare_precision684.py` |
| `workers/maintenance/prepare_reconciliation677.py` | `jobs/maintenance/prepare_reconciliation677.py` |
| `workers/maintenance/residual_diagnostics705.py` | `jobs/maintenance/residual_diagnostics705.py` |
| `workers/maintenance/review_reconciliation679.py` | `jobs/maintenance/review_reconciliation679.py` |

## 경로 변경 후 실행

프로젝트 루트(trader-data)에서 `python -m ...`으로 실행합니다. 예전 workers 모듈은 제거했습니다.
Dockerfile, 로컬 Compose, 배포 저장소의 Python Worker Compose도 새 진입점으로 맞췄습니다.
현재 운영 이미지에는 이 로컬 변경이 자동 적용되지 않습니다. 다음 배포 때 새 이미지를 만들어 실행 경로와 함께 반영해야 합니다.

`jobs/recovery/coordinated_scheduler.py`는 영속 복구 작업 실행기이며, Go 관리자의 정기 예약을 자동으로 활성화하는 파일은 아닙니다.
테스트용 외부 요청이나 DB 쓰기를 하지 않고 경로와 회귀를 검증했습니다.

## 2026-12-11 검증 결과

- 이동 전후 Python 전체 회귀: 각각 2,007개 통과, 48개 건너뜀. 모듈 경로가 포함된 매개변수 테스트 이름 2개를 대응시킨 뒤 전체 결과가 일치했습니다.
- 이동한 Python 파일 27개의 import와 모듈 경로 문자열을 제외한 AST를 대조해 함수 로직이 유지됐음을 확인했습니다.
- 현재 Python 파일 332개 구문 검사, 기본 Kafka 소비자와 KIS·BLS·SEC ETL의 CLI 도움말 실행 4개를 통과했습니다.
- Go `internal/worker` 테스트를 통과했습니다. 기존 워커 식별자, 예전 모듈, 새 모듈의 연결과 원본 토픽 설정 유지가 포함됩니다.
- trader-ai에서 참조하던 스크립트 59개는 import만 바뀌었음을 AST로 확인했습니다.
- 바탕화면 가이드·과제 문서의 데이터 소스 링크 279개를 확인했고 기존 체크 40개, 메모 16개와 저장 스크립트를 보존했습니다.
- DB·Kafka·AWS 실환경 통합 실행과 운영 배포는 수행하지 않았습니다. 서버와 엔드포인트 상태도 변경하지 않았습니다.

상세 이동표, 변경 전 파일 백업, 테스트 결과 대조는 작업 공간의 `output/hierarchy-reorg-20261211/`에 보관합니다.

## 2026-12-11, 통합 워커 파일명 변경

통합 처리 파일은 *_combined_worker.py로 이름을 바꿨습니다. 수집 전용 *_collector.py, ETL 전용 *_etl_worker.py와 구분해 읽습니다. 함수 본문과 기존 worker 식별자·출력 경로·계보 이름은 유지했습니다. 과거 코드 발췌나 저장 이력에는 이전 식별자가 남아 있을 수 있으며, 현재 파일은 갱신한 링크로 여세요.

| 이전 파일 | 현재 파일 |
|---|---|
| `jobs/kis/kis_price_worker.py` | `jobs/kis/kis_price_combined_worker.py` |
| `jobs/bls/bls_macro_worker.py` | `jobs/bls/bls_macro_combined_worker.py` |
| `jobs/sec/sec_financial_worker.py` | `jobs/sec/sec_financial_combined_worker.py` |


## 2026-12-11 구형 코드와 실험 산출물 정리

`archive/` 전체, 일회성 예제 4개, `experiments/sec/sec_sample_output/`의 생성 결과를 삭제했습니다. `tests/test_backfills.py`에서는 구형 아카이브를 검사하던 `PriceBarBackfillTest`의 2개 테스트와 전용 import만 제거했습니다. FNSPID, BLS RSS, 재무 검증과 복구·DB 통합 테스트는 유지했습니다. 삭제 파일 목록과 미커밋 변경 기록은 `output/cleanup-review-20261211/`에 있습니다.

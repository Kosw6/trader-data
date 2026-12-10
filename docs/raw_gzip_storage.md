# 원본 gzip 저장과 확장자별 읽기, 2026-12-10

로컬 코드 적용 완료. KIS, BLS, SEC의 기존 공통 저장기와 ETL 읽기,
coordinated-v1 파일 검증, 뉴스 재개 읽기에 공통 gzip 기능을 연결했다.
운영 배포, 기존 객체의 일괄 변환, AWS 청구액 확인은 이번 작업에 포함하지 않았다.

## 사용법과 형식

`LocalPipelineStorage.write_raw_json()`은 새 원본을 `.json.gz`로 저장한다.
`write_raw_bytes()`는 ICS, RSS XML 등을 `.ics.gz`, `.xml.gz`로 저장한다.
이미 압축된 GDELT `.zip`은 원래 바이트와 확장자를 유지한다.
정규화 테이블 미리보기 `.jsonl`에는 적용하지 않는다.

설정 `RAW_STORAGE_COMPRESSION=gzip`이 기본값이며 `none`이면 새 원본만 기존 방식으로 쓴다.
잘못된 설정은 저장 전에 거절한다. 읽기는 이 설정과 무관하게 파일 확장자로 결정한다.

| 확장자 | 읽기 경로 |
|---|---|
| `.json` | 기존 바이트를 JSON으로 해석 |
| `.json.gz` | 최대 32MiB로 해제한 뒤 JSON으로 해석 |
| `.xml.gz`, `.ics.gz` | 최대 32MiB로 해제해 원래 바이트 반환 |
| `.xml`, `.ics`, `.zip` | 원래 바이트 반환 |

`storage/raw_codec.py`는 경로 또는 URI의 마지막 `.gz`를 보고
`utils/compression/gzip_codec.py`를 호출한다. gzip 시작 바이트는 확장자 충돌을
거절할 때 사용하며, 확장자를 무시한 자동 해제나 손상 파일의 plain JSON 재시도는 하지 않는다.
경로의 `#`, `%` 및 Windows 드라이브 문자와 URI query를 구분한다.
압축 수준 6, `mtime=0`. 같은 실행 환경에서 재현성을 검증했으며 모든 Python/zlib 버전의
바이트 일치를 보장하지 않는다. 기존 불변 S3 객체와 바이트가 다르면 덮어쓰지 않고 중단한다.

## 호출 흐름과 검증

```text
Collector -> write_raw_json()/write_raw_bytes()
          -> 압축 전 내용 해시 -> encode_raw() -> gzip_compress()
          -> .json.gz/.xml.gz/.ics.gz 저장, 실제 저장 크기 기록
          -> S3일 때 조건부 PUT -> GET, 크기와 저장 바이트 SHA 검증
          -> 성공 후 임시 파일 정리 -> 원본 메타데이터 반환

ETL/뉴스 재개/복구 -> 원본 바이트 읽기 -> 확장자 분기 decode_raw()
                -> gzip이면 상한+1까지만 읽어 초과 거절
                -> JSON 해석 또는 바이트 반환 -> 각 경로의 기존 내용 검증
```

| 값 | 의미 |
|---|---|
| `content_hash`, `dedupe_key` | 압축 전 JSON 내용 또는 원본 바이트 기준, 기존 규칙 유지 |
| `object_size` | 실제 저장된 바이트 수, gzip이면 압축 후 크기 |
| S3 `raw-sha256`, `ChecksumSHA256` | S3에 저장한 압축 바이트 기준 |
| S3 `content-hash` | 압축 전 논리적 내용 해시 |

S3 키는 `kis/price_bar/<content_hash>.json.gz`처럼 복합 확장자를 보존한다.
`storage.s3.read()`는 여전히 저장 바이트를 반환하고 `read_json()`에서 해제한다.
S3 JSON은 최종 DB 내용 해시와 다시 대조한다. LOCAL 영속 복구는 저장 크기와 해제 후
내용 해시를 대조한다. 일반 LOCAL ETL 읽기는 기존 JSON 파싱 계약을 유지하며,
별도의 내용 해시 검증이 추가된 것으로 해석하지 않는다.

같은 `dedupe_key`가 이미 등록된 경우 KIS Collector, 공통 Repository, Combined Worker는
기존 URI, 저장 키, 크기, 저장 방식을 덮어쓰지 않는다. 기존 source ID와 계보는 유지한다.
기존 PROCESSED 상태도 수집 경로가 초기화하지 않는다.
coordinated-v1의 엄격한 계약에서는 기존 등록 크기와 새 표현의 크기가 다르면
`review_required`로 보류한다. 압축 변경을 이유로 과거 승인이나 계약을 자동 수정하지 않는다.
중복 수집으로 생긴 별도 표현은 자동 삭제하지 않으므로 반복·중복 작업이 많으면 추가 용량을 확인해야 한다.

## 측정 절감률과 KIS 1년 추정

공통 함수 테스트의 가상 주가 1,000행을 실제 임시 파일로 저장한 결과:
**163,109 -> 9,471바이트, 153,638바이트 감소, 94.19% 절감**.
이 자료는 실제 KIS 응답이 아니며 모든 KIS 파일에서 같은 비율을 보장하지 않는다.

기존 문서의 KIS 두 종목, 8페이지 표본 기록은 평균
**43.35 -> 5.04KiB, 88.38% 절감**이다.
이번에는 해당 원문을 다시 수집하지 않고 2026-12-07 측정 기록을 사용했다.

1만 종목, 종목·거래일마다 객체 1개, 연 252거래일(252만 객체)을 전제로 한다.
한 객체가 여러 일봉을 포함하는 매일 받은 응답 묶음이라는 가정이며,
종목별 1년치 가격을 한 번만 저장하는 경우와 다르다.

| 시나리오 | 압축 전 연말 용량 | 압축 후 연말 용량 | 연간 누적 용량 감소 | 절감률 |
|---|---:|---:|---:|---:|
| 50KiB 계획값에 가상 표본 비율 적용 | 120.16GiB | 6.98GiB | 113.19GiB | 94.19% |
| 기존 KIS 8페이지 평균 적용 | 104.18GiB | 12.11GiB | 92.07GiB | 88.38% |

가상 표본 시나리오는 `50KiB × (9471 / 163109)`로 gzip 파일 크기를 추정한다.
실제 KIS 비용 계획은 제한된 표본이라는 점을 감안해 두 번째 시나리오와 기존
여유값 50 -> 6KiB(88% 절감)도 함께 참고한다. 전체 종목 실측치가 아니다.
환산 시 1GiB = 1,073,741,824바이트를 사용한다.

## 기존 단가 가정을 고정한 S3 비용 비교

아래는 최신 가격 재조회가 아닌 기존 문서의 2026-12-07 단가 가정을 유지한 계산이다.
서울 S3 Standard 저장 $0.025/GiB·월, PUT $0.0045/1,000회,
GET $0.00035/1,000회, 환율 1,340원, VAT 10% 가정.
무료 크레딧, 기존 객체, EC2, EBS, DB, 유료 VPC 경로, 외부 전송과 CPU 증가 비용은 제외한다.

| 시나리오 | 연말 월 저장비, 전 -> 후 | 연말 월 S3 합계, 전 -> 후 | 첫 1년 총액, 전 -> 후 | 첫해 예상 절감액 |
|---|---:|---:|---:|---:|
| 가상 표본 비율 | 4,428 -> 257원 | 6,114 -> 1,943원 | 45,883 -> 20,858원 | 25,025원 |
| 기존 KIS 표본 평균 | 3,839 -> 446원 | 5,525 -> 2,133원 | 42,351 -> 21,993원 | 20,357원 |

월 요청비 약 1,686원은 22거래일, PUT 22만회와 GET 44만회(원격 검증+ETL)로 동일하다.
gzip은 객체 수와 요청 수를 줄이지 않는다. 첫해 요청비는 실제 연 252거래일로 계산하고,
자료가 균등하게 쌓여 연중 평균 용량이 연말의 절반이라고 가정한다.
연말 월 비용의 12배와 첫해 총액은 다르다. 실제 AWS 절감 실적은 아직 측정하지 않았다.
단가 출처 기록: [서울 S3 공개 가격표](https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/ap-northeast-2/index.json),
[S3 요금 조건](https://aws.amazon.com/s3/pricing/).

## 검증 결과와 직접 복기할 것

- 공통 함수 19개 + 저장·ETL·복구·등록 연결 12개, 합계 **31개 통과**.
- 기존 테스트를 포함한 로컬 전체: **2,007개 통과, 48개 건너뜀**, 실패 0, 외부 소켓 연결 0.
- Fake S3에서 불변 객체, 손상, 내용 변경과 해시 대사, 실패 파일 보존을 검증했다.
- 등록 SQL의 중복 처리는 바인딩 기호만 바꾼 SQLite 메모리 DB에서도 확인했다.
- 실제 PostgreSQL, AWS S3, KIS API를 이용한 운영 통합과 비용 청구 확인은 미실행이다.
- 사용자가 작성한 공통 gzip 코드와 AI가 연결한 저장·읽기·등록·테스트 변경을 구분해 복기한다.

```powershell
# trader-data 디렉터리, DB와 외부 서버 없이 실행
& '.\.venv\Scripts\python.exe' -B -X utf8 -m unittest tests.test_gzip_codec tests.test_raw_gzip_integration -v
```

주요 확인 순서: `gzip_codec.py` -> `storage/raw_codec.py` ->
`collectors/common.py` -> `storage/s3.py` -> `repositories/raw_repository.py` ->
`workers/etl/kis_price_etl_worker.py` -> `pipeline/readers/raw_reader.py`와
`pipeline/recovery/durable_raw.py` -> `repositories/news_repository.py`.
운영 전환은 읽기 호환 버전을 먼저 배포한 뒤 쓰기를 켠다. 구버전 ETL이 남아 있으면
`RAW_STORAGE_COMPRESSION=none`을 유지한다. 되돌릴 때도 새 gzip 원본을 읽는 코드까지 제거하지 않는다.

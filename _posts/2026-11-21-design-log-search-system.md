---
title: "하루 수십 TB 애플리케이션 로그를 검색하는 설계"
date: 2026-11-21 06:34:00 +0900
categories: [System Design, Observability]
tags: [logging, opentelemetry, kafka, clickhouse, loki, opensearch, system-design]
description: "서비스 3,000개가 하루 30TB 로그를 남길 때 최근 7일은 몇 초 안에 검색하고 오래된 로그는 싸게 보관하는 수집, 저장, 검색 구조를 설계한다."
mermaid: true
---

서비스 3,000개가 하루 30TB의 애플리케이션 로그를 남긴다. 장애가 나면 개발자는 지난 7일 로그에서 trace ID(요청 하나가 여러 서비스를 거치는 동안 계속 따라다니는 ID) 하나나 에러 문자열 하나를 몇 초 안에 찾아야 한다. 최근 7일은 빠르게 찾아야 하고, 90일에서 1년치는 거의 읽지 않지만 싸게 남겨야 한다. 그래서 무엇을 미리 색인하느냐가 검색 속도와 저장 비용을 함께 정한다.

기준: OpenTelemetry Collector 0.165, Fluent Bit 5.2, Vector 0.62, Kafka 4.4, ClickHouse 26.10, OpenSearch 3.10, Elasticsearch 9.5, Loki 3.7 (2026-11).

## 요구사항과 규모 가정

기능 요구사항은 다섯 가지다. 쿠버네티스 Pod와 VM의 stdout, 파일, OTLP(OpenTelemetry의 전송 프로토콜) 로그를 모은다. 서비스, 시간 범위, 심각도, 본문 단어로 찾는다. trace ID 하나로 여러 서비스의 로그를 모은다. 서비스별 분당 에러 수 같은 집계를 낸다. 테넌트(서비스를 가진 팀)마다 보존 기간을 7일, 30일, 90일, 1년 중에서 고른다.

비기능 요구사항은 먼저 시간 목표 셋이다. 로그가 생긴 뒤 30초 안에 검색돼야 한다. 7일 안에서 서비스 하나와 1시간 범위를 거는 쿼리는 p95(100번 중 95번째로 느린 응답) 3초 안에 끝나야 한다. 30일이 지난 로그는 분 단위 응답을 허용한다.

전달은 at-least-once(잃어버리지는 않지만 같은 줄이 두 번 들어갈 수는 있는 방식)이고, 중복 몇 줄은 허용한다. 개인정보는 저장 전에 지운다. 앱·웹 이벤트를 레이크로 모으는 일은 [이벤트 로그 파이프라인 글](/posts/design-event-log-pipeline/)의 몫이고, 여기서는 운영 로그만 다룬다. 아래 숫자는 모두 가정이다.

| 항목 | 계산 | 값 |
|---|---|---|
| 하루 원본 | 서비스 3,000개 × 평균 10GB | 30TB |
| 하루 줄 수 | 30TB / 줄당 500B | 600억 줄 |
| 평균 초당 | 600억 / 86,400 | 약 69만 줄/s, 약 347MB/s |
| 피크 초당 | 평균 × 3 | 약 208만 줄/s, 약 1.04GB/s |
| Kafka 디스크 | 30TB × 1/5(zstd) × 복제 3 × 보관 2일 | 36TB |
| Kafka 파티션 | 피크 208만 / 파티션당 소비 1만 줄/s | 208개 필요, 256개로 잡는다 |
| ClickHouse 하루 | 30TB × 1/10(압축) × 1.3(인덱스) | 약 4TB |
| 로컬 디스크 7일 | 4TB × 7일 × 레플리카 2 | 56TB |
| ClickHouse의 S3 구간 8~30일 | 4TB × 23일 × 레플리카 2 | 184TB, 월 약 $4,000 |
| 아카이브 1년 | 30TB × 1/10(Parquet zstd) × 365일 | 1,095TB, 월 약 $6,000 |
| 샤드 수 | 피크 1.04GB/s / 샤드당 100MB/s | 10.4개 분량, 12샤드 × 2 = 24대 |

S3 단가는 us-east-1 공개 가격표 기준이다. Standard가 GB-월 $0.021~0.023이고, Glacier Instant Retrieval(GIR, 저장은 싸고 꺼내 읽을 때 따로 요금이 붙는 등급)이 $0.004다. 아카이브 값은 첫 30일 90TB를 Standard에, 나머지 1,005TB를 GIR에 둔 것이다. 모든 테넌트가 1년을 고른 최악의 경우다.

## 전체 구조

```mermaid
flowchart LR
  APP["서비스 Pod·VM<br/>stdout, 파일, OTLP"] --> AG["OTel Collector 에이전트<br/>파싱, 개인정보 제거, 파일 큐"]
  AG -- "키 없음, zstd" --> K[["logs.app<br/>256 파티션, 2일"]]
  AG -. "한도 초과 테넌트" .-> KO[["logs.overflow"]]
  K --> GW["Collector 게이트웨이<br/>배치 INSERT"]
  KO --> GW
  GW --> CH[("ClickHouse 12샤드 × 2<br/>NVMe 7일, S3 30일")]
  CH -- "매일 D-1 내보내기" --> AR[("S3 Parquet 아카이브<br/>tenant/day, 30일 뒤 GIR")]
  Q["쿼리 API<br/>테넌트 인증, 한도"] --> CH
  Q -. "30일 이후" .-> AR
```

로그는 왼쪽에서 오른쪽으로 다섯 단계를 지난다.

1. 노드마다 뜬 에이전트가 파일을 tail한다. 줄을 OTLP 로그 모델(OpenTelemetry가 정한 로그 레코드 형식)의 필드로 바꾼다. 시각, 심각도, trace ID, span ID, 리소스 속성이 그 필드다. 그리고 Kafka에 쓴다.
2. Kafka는 ClickHouse가 느려지거나 멈춰도 2일치를 받아 두는 완충이다. [Kafka 보존 글](/posts/kafka-log-retention-and-compaction/)대로 Kafka는 다 쓰고 닫은 세그먼트 파일을 통째로 지우므로, 2일은 최소 보관 기간이다.
3. 게이트웨이는 Kafka에서 읽어 큰 배치로 ClickHouse에 넣는다.
4. ClickHouse는 part(INSERT 한 번마다 생기는 정렬된 데이터 파일 묶음)를 7일까지 로컬 NVMe에, 30일까지 S3 디스크에 두고 그 뒤 지운다.
5. 매일 전날(D-1) 데이터를 테넌트와 날짜 경로의 Parquet으로 한 번 내보낸다. 30일이 지난 조회는 쿼리 API가 이 파일을 직접 읽는다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| 역색인 | 단어마다 그 단어가 든 문서 목록을 미리 만들어 두는 색인 |
| 스트림 | Loki에서 레이블 조합 하나. 색인은 레이블만 갖고 본문은 압축 chunk에 있다 |
| 스킵 인덱스 | ClickHouse가 granule 묶음마다 요약을 남겨 읽지 않을 범위를 고르는 보조 색인 |
| granule | ClickHouse 정렬 키 색인의 단위. 기본 8,192행 |
| text 인덱스 | ClickHouse의 토큰 단위 역색인. 26.2부터 GA |
| 고카디널리티 필드 | trace ID, 사용자 ID처럼 고유값이 거의 줄마다 다른 필드 |
| 테넌트 | 보존 기간과 한도를 따로 갖는 단위. 이 설계는 서비스를 가진 팀 |
| 파싱 시점 | 필드를 적재할 때 뽑느냐 쿼리할 때 뽑느냐 |

## 무엇을 색인할까: 본문 전체 역색인 대신 컬럼 저장과 스킵 인덱스

로그를 찾게 하는 방법은 무엇을 미리 색인하느냐로 세 갈래다. 본문의 모든 단어를 색인하거나, 서비스 이름 같은 레이블만 색인하거나, 데이터를 정렬해 두고 건너뛸 범위를 알려 주는 요약만 둔다. OpenSearch·Elasticsearch, Loki, ClickHouse가 차례로 이 셋이다.

OpenSearch와 Elasticsearch는 본문 단어까지 역색인한다. 단어 검색이 가장 빠르다. 대신 색인과 원본을 레플리카 수만큼 로컬 디스크에 둔다. 색인 크기를 원본의 0.5배로만 잡아도, 자주 읽는 7일 hot 구간에 레플리카 포함 210TB가 든다.

샤드 수도 문제다. Elasticsearch가 권하는 샤드 크기 10~50GB의 위쪽으로 잡아도 하루 주 샤드가 300개다. 7일이면 레플리카 포함 4,200개다. 인덱스를 언제 새로 만들지는 ILM(인덱스 수명 주기 정책)이 정한다. 기본 `logs` 정책은 주 샤드가 50GB이거나 30일이 되면 rollover(새 인덱스로 쓰기를 넘기는 일)한다.

Elasticsearch에는 로그 저장량을 줄이는 인덱스 모드인 logsdb가 있다. 원본 JSON을 따로 저장하지 않고, 읽을 때 필드 값에서 원본을 다시 만들어 낸다. 이 방식을 synthetic `_source`라고 부른다. logsdb는 9.0부터 새 `logs-*-*` 데이터 스트림에 기본으로 켜지고, 벤치마크에서 저장량을 최대 60% 줄였다(색인 성능 10~20% 손해). 다만 그 바탕인 synthetic `_source`는 유료 구독 기능이다.

오래된 인덱스는 S3에 둔 스냅샷을 바로 검색하는 searchable snapshot으로 두고, 읽을 때 캐시한다. Elasticsearch는 이 기능에 Enterprise 라이선스가 필요하다. 가장 오래된 frozen 단계는 최근 검색한 부분만 로컬에 캐시한다. OpenSearch는 ISM(OpenSearch의 인덱스 수명 주기 정책)의 `snapshot`과 `convert_index_to_remote` 동작으로 같은 일을 하고, 그 인덱스는 `warm` 역할 노드가 읽는다.

Loki는 레이블만 색인한다. 레이블은 `service="checkout"` 같은 키-값 몇 개이고, 레이블 조합 하나가 스트림 하나다. 본문은 스트림마다 일정 시간치 줄을 모은 압축 블록인 chunk로 오브젝트 스토리지에 둔다. 압축은 기본 `chunk_encoding` 값인 gzip이다. 저장은 가장 싸다.

대신 레이블로 고른 스트림의 chunk를 시간 범위만큼 풀어 읽어야 한다. 전 서비스 1시간 에러 grep이면 하루 30TB의 1시간분인 원본 약 1.25TB를 훑는다. 레이블은 시리즈당 기본 15개까지다. 사용자 ID처럼 값이 끝없는 필드를 레이블로 두면 값마다 스트림이 따로 생긴다. 그러면 색인이 커지고 줄 몇 개짜리 작은 chunk가 쏟아진다.

ClickHouse는 행을 정렬 키 순서로 정렬해 컬럼마다 압축해 둔다. 쿼리가 오면 정렬 키 색인과 스킵 인덱스로 읽을 granule을 줄인다. 예를 들어 정렬 키가 `(tenant, service, ts)`이면, checkout 서비스의 최근 1시간을 묻는 쿼리는 그 범위의 granule만 읽고 나머지는 건너뛴다.

이 설계는 ClickHouse를 고른다. 세 가지 질의(trace ID 조회, 에러 grep, 집계) 중 집계는 컬럼 저장에서 가장 싸다. 그리고 26.2부터 text 인덱스가 GA가 되어 본문 단어 검색도 역색인으로 할 수 있게 됐다.

주의할 점은 INSERT 크기다. INSERT 한 번이 part 하나를 만들고, ClickHouse는 뒤에서 part를 병합한다. 작은 INSERT가 병합보다 빨리 part를 쌓으면 "too many parts" 오류로 INSERT를 거절한다. 그래서 게이트웨이는 파티션마다 수만 행 단위로 묶어 넣는다. 엔진별로 적재할 때 무엇을 미리 하는지와 이 오류는 [실시간 OLAP 엔진 글](/posts/realtime-olap-engines/)에 적었다.

아래 스케치는 테이블 하나에 컬럼, 색인 셋, 보존 규칙을 함께 정의한다. 마지막 SELECT는 checkout 서비스의 최근 1시간에서 connection과 timeout 두 단어가 다 든 줄을 찾는다.

```sql
-- 구조만 보여 주는 스케치, ClickHouse 26.10. 이름은 예시다
CREATE TABLE logs ON CLUSTER logs (
  ts        DateTime64(9) CODEC(Delta(8), ZSTD(3)),
  tenant    LowCardinality(String),
  service   LowCardinality(String),
  severity  LowCardinality(String),
  trace_id  String CODEC(ZSTD(3)),
  body      String CODEC(ZSTD(3)),
  attrs     Map(LowCardinality(String), String) CODEC(ZSTD(3)),
  INDEX idx_trace trace_id TYPE text(tokenizer = 'array'),
  INDEX idx_body lower(body) TYPE text(tokenizer = 'splitByNonAlpha'),
  INDEX idx_attr_val mapValues(attrs) TYPE bloom_filter(0.01) GRANULARITY 1
) ENGINE = ReplicatedMergeTree
PARTITION BY toDate(ts)
ORDER BY (tenant, service, ts)
TTL toDateTime(ts) + INTERVAL 7 DAY TO VOLUME 's3',
    toDateTime(ts) + INTERVAL 30 DAY DELETE
SETTINGS storage_policy = 'nvme_then_s3', ttl_only_drop_parts = 1;

SELECT ts, body FROM logs WHERE tenant = 'payments' AND service = 'checkout'
  AND ts >= now() - INTERVAL 1 HOUR AND hasAllTokens(lower(body), ['connection', 'timeout']);
```

색인 셋은 하는 일이 다르다. `idx_trace`는 trace ID 값 전체를 토큰 하나로 색인한다. `idx_body`는 본문을 소문자로 바꾼 뒤 영문자와 숫자가 아닌 문자에서 잘라 단어마다 색인한다. `idx_attr_val`은 속성 값에 bloom filter를 granule마다 둔다. bloom filter는 어떤 값이 "확실히 없다"는 것과 "아마 있다"는 것만 알려 주는 작은 비트 배열이다. TTL 두 줄은 7일 뒤 part를 S3 볼륨으로 옮기고 30일 뒤 지운다. `ttl_only_drop_parts = 1`은 행을 하나씩 지우지 않고, 모든 행의 기한이 지난 part를 통째로 버리게 한다.

정렬 키를 `(tenant, service, ts)`로 둔 건 대부분의 쿼리가 서비스 하나와 시간 범위를 걸기 때문이다. OTel Collector의 ClickHouse exporter 기본 테이블은 `(toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp)`로 5분 단위 시간 버킷을 앞에 둔다. 이쪽은 전 서비스의 최근 몇 분을 읽는 쿼리에 유리하다.

대가는 본문 검색 비용이다. text 인덱스는 bloom filter와 달리 거짓 양성(없는 값을 있다고 답하는 일)이 없다. 하지만 part마다 수십에서 수백 MB로 크고, 토큰이 수십억 개인 part를 병합할 때 메모리를 많이 쓴다.

## 필드는 언제 뽑을까: trace ID와 속성은 파싱하되 레이블이나 정렬 키에 두지 않는다

필드를 뽑는 시점에는 거래가 있다. 적재할 때 다 뽑으면 쿼리는 빠르지만, 서비스가 로그 형식을 바꿀 때마다 파서가 깨진다. 쿼리할 때 뽑으면 파서는 안 깨지지만 매번 본문을 다시 읽는다.

그래서 거의 모든 쿼리에 걸리는 필드만 적재 때 뽑는다. 구조화 로그는 에이전트가 JSON을 풀어 승격 필드 몇 개만 컬럼으로 뽑고 나머지는 `attrs` 맵에 넣는다. 승격 필드는 tenant, service, severity, trace_id, span_id, host다. 형식을 모르는 평문 줄은 시각과 심각도만 정규식으로 뽑고 본문은 그대로 둔다. 나머지 필드는 쿼리 때 `extract`(정규식으로 꺼내는 함수)나 `JSONExtractString`(JSON 경로로 꺼내는 함수)으로 뽑는다. 파싱에 실패한 줄도 버리지 않고 `parse_error` 속성을 달아 넣는다.

에이전트를 고를 때 물을 것은 하나다. 파일을 읽어 Kafka에 쓰고, Kafka가 막힐 때 노드 디스크에 버퍼를 둘 수 있는가. 후보 셋은 모두 된다.

- OTel Collector는 입력(receiver), 가공(processor), 출력(exporter)을 이어 붙이는 구조다. 파일 tail은 filelog receiver가, 필드 가공은 transform processor가, Kafka 쓰기는 kafka exporter가 맡는다. transform processor의 규칙은 OTTL(OpenTelemetry Transformation Language, "이 속성을 지워라" 같은 규칙을 짧은 식으로 적는 언어)로 쓴다. 이 셋은 로그에서 beta 단계다. 디스크 영속 큐는 `file_storage` 확장으로 둔다.
- Fluent Bit은 tail 입력, kafka 출력, mmap 기반 파일시스템 버퍼를 쓴다.
- Vector는 file 소스, kafka 싱크, disk 버퍼를 쓴다. 가공은 VRL(Vector Remap Language, Vector의 변환 스크립트 언어)로 쓰는 `remap` 변환과 `redact` 함수로 한다.

이 설계는 OTel Collector를 고른다. trace ID와 span ID가 OTLP 로그 모델의 정식 필드라 트레이싱과 이름이 맞는다. 게이트웨이도 같은 Collector의 kafka receiver와 ClickHouse exporter(logs beta)로 짤 수 있다.

Kafka 레코드에는 키를 두지 않는다. 키가 없으면 레코드가 여러 파티션에 흩어진다. 키를 서비스로 두면, 로그를 루프로 찍는 서비스 하나가 파티션 하나에 몰려 그 파티션만 밀린다.

trace ID를 어디에 둘지는 엔진마다 답이 다르다. 공통 문제는 값이 거의 줄마다 다르다는 점이다.

Loki에서 trace ID를 레이블로 두면 줄마다 새 스트림이 생긴다. 그래서 structured metadata(색인하지 않고 줄 옆에 붙여 저장하는 키-값)에 두고 `{service="checkout"} | trace_id="..."`처럼 거른다. 레이블로 스트림을 먼저 고르고, 그 스트림의 줄을 읽으며 trace_id 값을 비교하는 방식이다. 색인은 커지지 않지만 레이블로 고른 범위는 다 읽는다.

이 읽기를 줄이는 기능이 bloom 가속이다. chunk마다 structured metadata 값의 bloom filter를 만들어, 찾는 값이 없는 chunk를 건너뛴다. 아직 실험 기능이고, 켜지 않으면 고른 스트림의 chunk는 다 읽는다. 셋을 비교하면 이렇다. 레이블은 가장 빠르지만 값 종류가 적은 필드에만 쓸 수 있다. structured metadata는 값이 많아도 되지만 읽으면서 거른다. bloom은 그 읽기를 줄이는 대신 실험 기능을 운영해야 한다.

ClickHouse에서는 trace ID를 정렬 키에 넣지 않고 text 인덱스로 찾는다. 정렬 키에 없으니 7일 조회는 모든 part의 인덱스를 열어 본다. 하지만 인덱스가 값과 맞는 위치를 정확히 알려 주니 그 행만 읽는다.

Parquet 아카이브의 trace ID 컬럼에는 bloom filter를 켠다. Parquet은 파일 조각마다 컬럼의 최솟값과 최댓값(min/max)을 적어 두고 범위 밖 조각을 건너뛴다. trace ID처럼 무작위 값은 조각마다 범위가 넓어 이 정보로는 건너뛸 수 없다. [파일 포맷 비교 글](/posts/file-formats-compared/)대로 Parquet bloom filter는 이런 컬럼을 위한 것이고, `=`와 `IN`에만 쓰인다.

## 오래된 로그는 어디에 둘까: 로컬 7일, S3 30일, 그 뒤는 Parquet 한 벌

ClickHouse는 TTL로 part를 NVMe 볼륨에서 S3 디스크 볼륨으로 옮긴다. 문제는 레플리카다. S3 디스크에서도 ReplicatedMergeTree의 레플리카는 각자 자기 사본을 S3에 쓴다.

레플리카끼리 S3 파일 한 벌을 나눠 쓰고 메타데이터만 복제하는 방식을 zero-copy replication이라고 한다. 이 기능은 22.8부터 기본으로 꺼져 있고 운영에 권하지 않는다. 그래서 S3 구간의 데이터도 두 벌이다. 1년을 이 방식으로 두면 4TB × 358일 × 2 = 2,864TB이고, Standard 단가로 월 약 $60,000이 든다.

그래서 ClickHouse는 30일까지만 들고, 아카이브는 따로 한 벌로 만든다. 매일 전날 데이터를 ClickHouse가 S3에 Parquet 파일로 직접 쓴다. 쓰는 문장은 `INSERT INTO FUNCTION s3(..., 'Parquet') PARTITION BY tenant`다. s3 테이블 함수를 INSERT 대상으로 두면 SELECT 결과가 ClickHouse 테이블이 아니라 S3 파일로 나간다. `PARTITION BY tenant`는 테넌트마다 파일을 나눠 `tenant=<t>/day=<d>/` 경로에 쓴다. 내보내기는 레플리카마다 따로 쓰지 않고 한 노드에서 INSERT 한 번으로 쓰니, 레플리카 수와 상관없이 S3에는 한 벌만 남는다.

지우는 일은 S3 lifecycle 규칙(prefix마다 정한 기간이 지나면 객체를 옮기거나 지우는 S3 설정)이 맡는다. 테넌트 prefix마다 보존 기간이 지나면 지운다. 규칙은 버킷당 1,000개까지라, 테넌트가 더 많으면 보존 기간을 경로 앞에 둔다. 그러면 규칙은 보존 기간 종류만큼만 있으면 된다.

비용은 이렇게 계산한다. 1년 테넌트는 30일 뒤 GIR로 옮긴다. 원본 1GB가 압축하면 0.1GB라, 원본 GB-월당 비용은 0.1GB × $0.004 = $0.0004다.

GIR은 최소 보관 기간이 90일이다. 90일 테넌트는 GIR에 60일만 두고 지워도 90일치가 청구된다. 그래도 GB당 $0.004 × 3개월 = $0.012로, Standard-IA에 60일 두는 값($0.0125 × 2 = $0.025)보다 싸서 같은 규칙을 쓴다.

GIR은 읽을 때 GB당 $0.03이 붙는다. 하루치 3TB를 다 훑으면 $90이다. 그래서 쿼리 API는 30일 이후 조회에 테넌트와 날짜를 필수로 받는다. 날짜 경로마다 파일이 크게 나오니 [오브젝트 스토리지 글](/posts/object-storage-semantics/)의 prefix당 초당 PUT 3,500건 한도에는 닿지 않는다.

## 한 팀의 폭주는 어떻게 막을까: 적재와 쿼리 양쪽에 테넌트 한도를 건다

에이전트는 DaemonSet(노드마다 Pod를 하나씩 띄우는 쿠버네티스 배포 방식)이다. 그래서 한 노드의 Collector가 여러 테넌트의 로그를 함께 보낸다. Kafka quota(브로커가 클라이언트마다 초당 바이트를 제한하는 기능, `producer_byte_rate`)는 사용자나 client-id 단위로만 걸린다. 한 Collector 안에 섞인 테넌트를 나누지 못한다.

그래서 에이전트가 직접 센다. 테넌트마다 분당 바이트를 세고, 하루 예산을 넘긴 테넌트의 DEBUG 줄은 버리고 나머지는 `logs.overflow`로 보낸다. overflow를 읽는 게이트웨이는 수를 적게 둔다. 그래서 한 팀이 폭주해도 다른 팀의 30초 신선도는 밀리지 않는다. 버린 줄 수는 테넌트별 지표로 남긴다.

쿼리 쪽에서 막을 것은 둘이다. 남의 행을 보는 일과, 쿼리 하나가 클러스터를 독차지하는 일이다.

남의 행은 두 겹으로 막는다. 쿼리 API가 테넌트 조건과 시간 범위를 강제로 붙인다. 그리고 ClickHouse row policy(사용자나 역할마다 볼 수 있는 행 조건을 테이블에 거는 기능)로 다른 테넌트의 행을 한 번 더 막는다.

쿼리 크기는 역할별 settings profile(역할에 묶어 두는 설정 묶음)로 제한한다. 실행 시간 `max_execution_time`, 메모리 `max_memory_usage`, 읽는 바이트 `max_bytes_to_read`를 건다. 대화형 조회와 아카이브 내보내기가 자원을 다투는 문제는 workload scheduling으로 푼다. CPU, 메모리, 디스크 IO를 두 작업 사이에 비율로 나누는 기능이다. 기본으로 꺼져 있고 `CREATE RESOURCE`와 `CREATE WORKLOAD`로 정의한다.

Loki는 이 부분이 기본 내장이다. 요청의 `X-Scope-OrgID` 헤더로 테넌트를 나누고, 한도를 테넌트마다 덮어쓴다. 적재 속도 `ingestion_rate_mb`(기본 4), 스트림 수 `max_global_streams_per_user`(기본 5,000), 쿼리를 쪼개는 시간 단위 `split_queries_by_interval`(기본 1h)가 그 예다.

개인정보는 Kafka에 닿기 전에 지운다. Collector의 transform processor가 OTTL `replace_pattern`(정규식에 맞는 부분을 바꾸는 함수)으로 이메일과 전화번호 패턴을 가린다. 요청 헤더의 토큰과 쿠키 속성은 지운다. 민감 값을 가리는 전용 redaction processor도 있지만 로그에서는 alpha 단계라 쓰지 않는다.

사용자 ID는 조인에 필요하면 HMAC(비밀 키를 섞어 만드는 해시) 토큰으로 바꾼다. 그냥 해시하거나 모든 행에 같은 salt를 섞은 값은, 가능한 ID를 전부 넣어 보면 되돌릴 수 있다. 그래서 [접근 제어와 개인정보 글](/posts/data-access-control-and-pii/)대로 데이터 밖에 둔 키로 HMAC을 만든다.

## 선택지 비교

| | 이 설계: ClickHouse + Parquet 아카이브 | OpenSearch·Elasticsearch | Loki |
|---|---|---|---|
| 색인 | 정렬 키, text 인덱스, bloom filter | 모든 단어의 역색인 | 레이블만 |
| 에러 grep 1시간 | text 인덱스로 granule을 고른다 | 가장 빠르다 | 고른 스트림의 chunk를 다 푼다 |
| 집계 | 컬럼 스캔, 가장 싸다 | doc values 집계 | 메트릭 쿼리로 chunk를 읽는다 |
| 7일 저장 | 56TB | 210TB | 가장 작다 |
| 콜드 구간 | Parquet 한 벌, GIR | searchable snapshot, Elasticsearch는 Enterprise | 같은 chunk를 보존 기간만큼 |
| 멀티테넌시 | row policy, profile, workload를 직접 짠다 | 인덱스나 별칭으로 나눈다 | 헤더와 테넌트별 한도가 내장 |
| 운영 부담 | 병합과 part 수 관리 | 샤드 수와 힙 관리 | 레이블 설계 관리 |

본문 검색이 대부분이고 집계가 드물면 OpenSearch 쪽이 맞다. 쿼리가 거의 서비스와 시간으로만 좁혀지면 Loki가 가장 싸다.

## 장애와 재처리

| 장애 | 복구 |
|---|---|
| Kafka에 쓰지 못함 | 에이전트 영속 큐가 노드 디스크에 쌓는다. 큐가 차면 새로 들어오는 로그가 버려지므로 그 수를 센다 |
| ClickHouse가 느리거나 멈춤 | Kafka 2일이 완충이다. 게이트웨이는 커밋된 오프셋부터 다시 넣는다 |
| 재시도로 같은 배치가 다시 들어감 | Replicated 테이블은 최근 블록 10,000개와 1시간(`replicated_deduplication_window`, `replicated_deduplication_window_seconds` 기본) 안의 해시로 블록 전체가 같은 재시도만 건너뛴다. 6시간 멈춘 뒤의 재시도는 걸러지지 않는다. 배치 경계가 바뀐 중복은 남기고 허용한다 |
| 파싱 불가 줄 | 버리지 않고 본문 그대로 `parse_error`를 달아 넣는다 |
| 아카이브 내보내기 실패 | 그 날짜 경로를 지우고 같은 쿼리로 다시 쓴다. ClickHouse에 30일이 있어 그 안에서만 다시 만들 수 있다 |
| ClickHouse 데이터 손실 | 아카이브 Parquet을 `s3()` 테이블 함수로 읽어 다시 넣는다. 아직 내보내지 않은 날짜는 Kafka 2일에서 다시 읽는다 |

중복 제거 행을 풀어 쓰면 이렇다. ClickHouse는 받은 블록마다 해시를 남기고, 같은 해시의 블록이 다시 오면 버린다. 해시는 최근 1만 블록과 1시간 안의 것만 기억한다. 그래서 같은 배치를 그대로 다시 보낸 재시도만 걸러지고, 배치를 다르게 자른 재시도나 오래 멈춘 뒤의 재시도는 중복으로 남는다.

지켜볼 지표는 여섯 개다.

- 에이전트 영속 큐 크기와 버린 줄 수
- 게이트웨이 컨슈머 lag(아직 읽지 못한 양을 시간으로 잰 값)
- ClickHouse 파티션당 활성 part 수와 INSERT 지연
- 테넌트별 적재 바이트와 overflow 비율
- 쿼리 p95와 한도로 거절된 쿼리 수
- 아카이브 내보내기의 완료 시각과 날짜별 행 수 대조

## 규모가 10배가 되면

하루 300TB, 피크 약 10.4GB/s다. 샤드를 120개, 노드를 240대로 늘리면 샤드당 하루 50억 줄은 지금과 같다.

그만큼 늘리기 전에 먼저 닿는 곳은 ClickHouse 병합이다. text 인덱스는 병합 때 다시 만들어지고, 토큰이 많을수록 메모리를 많이 쓴다. 그래서 본문 text 인덱스는 INFO 이상 테이블에만 두고, DEBUG는 인덱스 없는 별도 테이블로 나눈다.

text 인덱스에는 한계가 하나 더 있다. 2^32(약 42억) 행이 넘는 part에는 만들어지지 않는다. 아직은 닿지 않는다. 줄당 압축 크기가 약 67B라, 기본 병합 상한(`max_bytes_to_merge_at_max_space_in_pool`) 150GiB짜리 part도 약 24억 행이기 때문이다.

Kafka는 파티션 2,080개 남짓이 필요해 클러스터를 지역이나 테넌트 묶음으로 나눈다. 아카이브는 월 약 $60,000이 된다. 그래서 보존 1년은 기본값이 아니라 예산을 가진 테넌트만 고르게 하고, DEBUG는 샘플링한다. 서비스별 분당 에러 수 같은 고정 집계는 materialized view(INSERT 때 집계를 미리 계산해 다른 테이블에 쌓는 장치)로 미리 만들어 원본 스캔에서 뺀다.

## 참고 자료

- [Elasticsearch: Size your shards](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards), [Logs data streams (logsdb)](https://www.elastic.co/docs/manage-data/data-store/data-streams/logs-data-stream), [Searchable snapshots](https://www.elastic.co/docs/deploy-manage/tools/snapshot-and-restore/searchable-snapshots), [`logs@lifecycle.json` (v9.5.6)](https://github.com/elastic/elasticsearch/blob/v9.5.6/x-pack/plugin/core/template-resources/src/main/resources/logs@lifecycle.json)
- [OpenSearch 3.10: ISM supported operations](https://docs.opensearch.org/latest/im-plugin/ism/policies-operations/), [Searchable snapshots](https://docs.opensearch.org/latest/tuning-your-cluster/availability-and-recovery/snapshots/searchable_snapshot/); [Grafana Loki 3.7: Labels](https://grafana.com/docs/loki/latest/get-started/labels/), [Structured metadata](https://grafana.com/docs/loki/latest/get-started/labels/structured-metadata/), [Configuration](https://grafana.com/docs/loki/latest/configure/)
- [ClickHouse: Full-text search with text indexes](https://clickhouse.com/docs/engines/table-engines/mergetree-family/textindexes), [MergeTree (skip indexes, TTL, storage policies)](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree), [Workload scheduling](https://clickhouse.com/docs/operations/workload-scheduling), [replicated_deduplication_window](https://clickhouse.com/docs/operations/settings/merge-tree-settings)
- [OpenTelemetry Collector Contrib v0.165.0 (filelog, transform, kafka, clickhouse exporter)](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/v0.165.0), [Fluent Bit: Buffering](https://docs.fluentbit.io/manual/pipeline/buffering), [Vector: Kafka sink](https://vector.dev/docs/reference/configuration/sinks/kafka/)
- [Amazon S3 storage classes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-class-intro.html), [Amazon S3 pricing](https://aws.amazon.com/s3/pricing/)

## English summary

This design keeps application logs in ClickHouse for 30 days: seven on local NVMe and the rest on an S3 disk. It also keeps one Parquet copy per tenant and day in S3 for up to a year. Agents built on the OpenTelemetry Collector parse a few promoted fields, remove personal data, and write unkeyed records to Kafka, which buffers two days if ClickHouse slows down. Trace IDs and body words are found through ClickHouse text indexes, not the sort key, which stays tenant, service, and time. The archive lives outside ClickHouse because each replica on an S3 disk writes its own copy in S3 Standard. The archive is a single copy that moves to Glacier Instant Retrieval after 30 days, so keeping a year inside the cluster would cost about ten times as much.

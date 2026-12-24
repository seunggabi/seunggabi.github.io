---
title: "Hive 파티션은 메타스토어와 어긋나면 에러 없이 빈 결과를 낸다"
date: 2026-11-20 05:12:00 +0900
categories: [Lakehouse & Storage, Partitioning]
tags: [hive, partitioning, athena, aws, spark, concept]
description: "S3에 파티션 폴더와 파일이 있어도 메타스토어에 등록되지 않으면 Athena가 에러 없이 0건을 내는 이유와 MSCK REPAIR 등 대처를 정리한다."
---

S3에 `dt=2026-11-19/` 폴더가 생겼고 파일도 들어 있는데, Athena에서 그날을 조회하면 0건이 나온다. 에러는 없다.

Hive 스타일 테이블(파티션을 `key=value` 폴더로 나누고, 파일 목록은 쿼리 때마다 폴더를 나열해서 얻는 테이블)의 파티션은 두 곳에 따로 있다. 저장소의 디렉터리와 메타스토어(테이블 스키마와 파티션 목록을 들고 있는 카탈로그 서비스)의 파티션 항목이다. 쿼리 엔진은 메타스토어에 등록된 파티션만 읽는다. 두 곳을 맞추는 일은 쓰는 쪽이 따로 해야 한다.

광고 리포트 배치의 S3 계정 간 복사 잡에서는 복사를 마친 뒤 `MSCK REPAIR TABLE`을 돌리는 단계가 이 일을 맡았다.

버전은 Hive 4.0, Spark 4.3, Athena 엔진 버전 3 기준이다.

## 파티션 하나는 디렉터리 하나와 메타스토어 항목 하나다

`PARTITIONED BY (dt string)` 테이블에 `dt='2026-11-19'` 파티션이 있다는 말은 두 가지를 뜻한다. 테이블 위치 아래 `dt=2026-11-19/` 디렉터리에 파일이 있다. 그리고 메타스토어(Hive Metastore나 AWS Glue Data Catalog)에도 그 값과 위치가 등록돼 있다.

쿼리는 세 단계로 읽는다. 메타스토어에서 파티션 목록을 받고, WHERE 조건으로 거르고(partition pruning, 읽을 파티션 디렉터리를 미리 골라내는 것), 남은 파티션 위치의 파일을 나열해서 읽는다.

[컬럼 파일과 프루닝 글](/posts/columnar-files-and-pruning/)에서 다룬 두 가지가 이 단계에서 일어난다. 하나는 Athena가 파티션 위치의 파일을 나열하는 일이고, 다른 하나는 Glue 파티션 필터 pushdown(WHERE 조건을 Glue에 넘겨 맞는 파티션 항목만 받아 오는 것)이다.

두 곳이 어긋나면 결과는 이렇게 갈린다.

| 디렉터리와 파일 | 메타스토어 항목 | 쿼리 결과 |
|---|---|---|
| 있음 | 있음 | 정상 |
| 있음 | 없음 | 그 파티션은 0건, 에러 없음 |
| 지워짐 | 있음 | 읽을 파일이 없어 0건. Athena의 MSCK는 이 항목을 지우지 않는다 |
| 쓰는 중 | 있음 | 그 순간 디렉터리에 있는 파일만 읽는다 |
| 다른 경로에 있음 | 있음 | 등록된 위치만 읽는다 |

넷째 줄은 Hive 스타일 테이블에 테이블 단위 커밋(여러 파일을 한 순간에 함께 보이게 하는 장치)이 없어서 생긴다. 읽는 쪽은 쿼리할 때 디렉터리를 나열하고, 쓰는 쪽은 파일을 하나씩 놓는다.

그래서 순서를 어떻게 잡아도 빈틈이 있다. 등록을 먼저 하면 반쯤 쓴 상태가 보일 수 있다. 파일을 먼저 놓으면 등록할 때까지 둘째 줄 상태가 된다.

Hive나 Spark가 `INSERT`로 직접 쓰면 파일과 메타스토어 항목이 같이 생긴다. 이때 남는 위험은 덮어쓰는 범위다.

Spark 데이터 소스 테이블은 `INSERT OVERWRITE`를 할 때 기본으로 정적(static) 방식을 쓴다. PARTITION 절에 적은 값에 맞는 파티션을 먼저 모두 지우고 새로 쓰는 방식이다. `INSERT OVERWRITE ... PARTITION (dt)`처럼 값을 하나도 고정하지 않으면 모든 파티션이 조건에 맞으니 테이블 전체가 지워진다. 예를 들어 30일치가 있는 테이블에 11-19 하루치만 넣어도, 끝나면 11-19 하나만 남는다.

이 기본값을 정하는 키가 `spark.sql.sources.partitionOverwriteMode`이고 기본값이 `STATIC`이다. 날짜 파티션만 바꾸는 쓰기는 [멱등 DAG 글](/posts/airflow-idempotent-dags/)과 [지표 테이블 grain 글](/posts/metric-table-grain/)에 적었다.

외부(external) 테이블(메타스토어는 스키마와 위치만 알고, 데이터 파일은 관리하지 않는 테이블)로 만들면 `DROP TABLE`은 메타데이터만 지우고 데이터는 남긴다. Athena의 Hive 스타일 테이블이 이 방식이다. 단, Hive 4.0부터 `external.table.purge=true`인 외부 테이블은 데이터까지 지운다.

외부 테이블에서는 다른 잡이 S3나 HDFS에 데이터를 직접 쓴다. 메타스토어는 그 잡이 무엇을 썼는지 모르니, 등록 단계가 따로 필요하다.

## 등록 방법마다 언제, 얼마나 훑는지가 다르다

등록 방법은 여럿이지만 묻는 것은 하나다. 새로 쓴 파티션을 메타스토어에 언제, 얼마나 훑어서 알리느냐다.

아래 SQL은 외부 테이블을 하나 만들고, 파티션을 등록하는 두 방법을 보여 준다. 어느 파티션을 썼는지 알면 그 값만 직접 넣고, 모르면 테이블 위치 아래를 전부 훑어 찾는다.

```sql
-- 외부 테이블
CREATE EXTERNAL TABLE logs (user_id string, event string)
PARTITIONED BY (dt string)
STORED AS PARQUET
LOCATION 's3://bucket/logs/';

-- 쓴 파티션을 알 때: 그 파티션만 등록한다
ALTER TABLE logs ADD IF NOT EXISTS PARTITION (dt='2026-11-19');

-- 모를 때: 테이블 위치 아래를 전부 훑는다 (Hive, Spark 문법)
MSCK REPAIR TABLE logs SYNC PARTITIONS;
```

| 방법 | 등록 시점 | 훑는 범위 | 못 잡는 것 |
|---|---|---|---|
| `ALTER TABLE ADD PARTITION` | 쓴 잡이 끝난 직후 | 없음, 값을 직접 준다 | 잡이 빠뜨린 파티션 |
| `MSCK REPAIR TABLE` | 실행할 때 | 테이블 위치 전체 | Hive 스타일이 아닌 경로 |
| Glue 크롤러 | 스케줄마다 | 크롤 대상 경로 | 증분 크롤은 기존 파티션의 변경과 삭제 |
| Glue ETL `enableUpdateCatalog` | 쓰는 동안 | 없음 | 그 잡 밖에서 쓴 파일 |
| Athena 파티션 프로젝션 | 등록하지 않는다 | 없음 | 프로젝션을 지원하지 않는 엔진 |

`ADD PARTITION`은 `IF NOT EXISTS`를 붙이면 다시 돌려도 에러가 나지 않고, `key=value` 모양이 아닌 경로는 `LOCATION`을 직접 준다.

`MSCK REPAIR TABLE`은 디렉터리와 메타스토어를 비교해서 차이를 고친다. 고치는 방향이 세 가지다.

- ADD(기본값): 디렉터리는 있는데 메타스토어에 없는 파티션을 추가한다.
- DROP: 디렉터리가 사라진 메타스토어 항목을 지운다.
- SYNC: ADD와 DROP을 같이 한다.

작은 예로 보면 차이가 분명하다. S3에는 `dt=11-18/`, `dt=11-19/`가 있고, 메타스토어에는 `11-17`, `11-18`이 있다고 하자.

| 옵션 | 결과 메타스토어 | 한 일 |
|---|---|---|
| ADD | 11-17, 11-18, 11-19 | 11-19 추가 |
| DROP | 11-18 | 11-17 삭제 |
| SYNC | 11-18, 11-19 | 11-19 추가, 11-17 삭제 |

DROP과 SYNC는 HIVE-17824로 Hive 3.0.0에 들어왔고 2.4.0에도 백포트됐다. Spark SQL도 `[MSCK] REPAIR TABLE ... [{ADD|DROP|SYNC} PARTITIONS]`와 `ALTER TABLE RECOVER PARTITIONS`를 받는다.

Athena의 MSCK는 ADD만 한다. 위 예에서 11-17 항목은 그대로 남는다. 지운 파티션은 `ALTER TABLE DROP PARTITION`으로 따로 빼야 한다.

MSCK의 비용은 나열에서 나온다. 테이블 위치와 그 하위 폴더를 전부 훑으므로 파티션이 쌓일수록 느려진다.

Hive는 이 작업을 묶음으로 나눠 처리한다. 한 번에 넣는 개수는 `hive.msck.repair.batch.size`로 정하고, 4.0 기본값은 3000개다. Athena에서는 MSCK가 시간 초과로 끊기면 일부 파티션만 추가된 채 남는다. 다 들어갈 때까지 다시 돌려야 한다. 매일 파티션을 더하는 용도라면 `ADD PARTITION`이 낫다.

광고 리포트 배치의 S3 get/put 잡은 날짜마다 객체를 다른 계정으로 복사한 뒤 `MSCK REPAIR TABLE`로 새 날짜 디렉터리를 등록했다. 테이블 이름은 enum에 있는 값만 받았다.

글에 적힌 구조로 추론하면, 이 방식에서는 잡이 대상 테이블의 경로 규칙을 몰라도 된다. 복사에 성공한 날짜는 디렉터리가 생겼으니 모두 등록된다. 대가는 실행마다 테이블 위치 전체를 나열한다는 점이다. 잡이 날짜 범위를 인자로 받으니, 파티션이 많아지면 그 범위만 `ADD PARTITION IF NOT EXISTS`로 등록하는 쪽으로 옮길 수 있다.

Glue 크롤러(S3 경로를 주기적으로 훑어 스키마를 추론하고 Glue에 테이블과 파티션을 만드는 AWS 서비스)는 스키마 추론과 파티션 등록을 같이 한다. 한 폴더 수준에서 스키마가 대부분 비슷하면 한 테이블의 파티션으로 묶고, 아니면 테이블을 따로 만든다.

증분 크롤(`CRAWL_NEW_FOLDERS_ONLY`)은 지난번 이후 새로 생긴 폴더만 훑어 추가한다. 그래서 기존 파티션의 수정과 삭제는 잡지 못한다. 스키마 변경과 삭제 처리도 `LOG`로 고정된다. 바뀐 것을 로그에만 남기고 카탈로그에는 반영하지 않는다는 뜻이다.

크롤러 스케줄 사이에는 표의 둘째 줄, 파일은 있는데 항목이 없는 상태가 이어진다. 이 간격을 없애려면 쓰는 잡이 직접 등록하면 된다. Glue ETL 잡에서 `enableUpdateCatalog`와 `partitionKeys`를 주면 쓰면서 파티션을 등록하므로 크롤러를 다시 돌릴 필요가 없다.

## 파티션 프로젝션은 메타스토어 조회를 계산으로 바꾼다

Athena는 보통 Glue에 파티션 목록을 달라고 요청(`GetPartitions`)한 다음 프루닝한다. 파티션 프로젝션을 켜면 이 요청을 하지 않는다. 테이블 속성에 적은 범위와 형식으로 파티션 값과 위치를 직접 계산한다. 그러면 등록 단계가 없어진다.

아래 설정은 `dt`가 2025-01-01부터 오늘까지 하루 간격의 `yyyy-MM-dd` 날짜라고 Athena에 알려 준다. 마지막 줄은 계산한 `dt` 값을 S3 경로에 끼워 넣는 틀이다.

```sql
ALTER TABLE logs SET TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.range' = '2025-01-01,NOW',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://bucket/logs/dt=${dt}/'
);
```

줄별로 보면 이렇다.

- `projection.enabled`: 이 테이블에 프로젝션을 켠다.
- `projection.dt.type`, `projection.dt.format`: `dt`는 날짜이고 `2026-11-19` 모양이다.
- `projection.dt.range`: 2025-01-01부터 쿼리하는 시점(`NOW`)까지다.
- `projection.dt.interval`, `projection.dt.interval.unit`: 값은 1일 간격이다.
- `storage.location.template`: `dt=2026-11-19`를 조회하면 `s3://bucket/logs/dt=2026-11-19/`를 읽는다.

`WHERE dt = '2026-11-19'`로 조회하면 Athena는 Glue를 부르지 않고 이 규칙만으로 읽을 경로 하나를 만든다.

켜는 순간 Athena는 Glue에 등록된 파티션 항목을 무시한다. 그래서 몇 가지가 달라진다.

- date 타입 값은 쿼리 시점에 UTC 기준으로 만든다.
- S3에 없는 파티션도 만들어 내고, 에러 없이 0건을 돌려준다. 범위 밖의 값을 물어도 0건이다. 계산한 파티션의 절반 넘게 비어 있으면 일반 파티션이 낫다.
- 모든 엔진이 읽는 설정은 아니다. Trino Hive 커넥터는 지원한다. 같은 테이블을 EMR의 Spark, Redshift Spectrum, Athena for Spark로 읽으면 Glue의 파티션 항목을 쓴다.
- `SHOW PARTITIONS`는 계산한 파티션을 보여 주지 않는다.

셋째 항목 때문에 프로젝션만 믿고 등록을 멈추면, Athena에서는 보이는 데이터가 Spark에서는 안 보인다. 여러 엔진이 같은 테이블을 읽는다면 등록은 계속하고, 프로젝션은 Athena의 조회 속도를 위해 얹는 쪽이 된다.

## 원본 폴더와 테이블 사이에도 같은 간격이 있다

[Spark Streaming 글](/posts/spark-streaming-to-hive/)의 스트리밍 잡은 이벤트 시각으로 HDFS 날짜 폴더에 텍스트를 붙여 썼다. 일 배치가 그 폴더를 읽어 Hive 테이블의 날짜 파티션으로 올렸다.

7일까지 늦게 오는 로그는 일 배치가 돈 뒤에 원본 폴더로 들어올 수 있다. 구조로 보면 이 로그는 파일은 있는데 테이블에는 아직 없는 상태가 된다. 적재 잡이 시작일과 종료일을 받으니 그 범위를 다시 돌리면 들어갔을 것이다. 이벤트 시각으로 폴더를 나눈 덕에 다시 돌릴 범위가 날짜 폴더 몇 개로 정해진다.

이 간격 자체를 없앤 것이 테이블 포맷이다. [Iceberg 테이블 포맷 글](/posts/iceberg-table-format/)에서 본 것처럼 Iceberg는 커밋마다 매니페스트(manifest, 데이터 파일이나 delete 파일의 목록. 파일마다 파티션 값과 컬럼 min/max 통계가 붙는다)에 데이터 파일 목록을 남긴다. 그래서 읽는 쪽이 디렉터리를 나열하지 않고, 파티션을 따로 등록할 단계도 없다.

## 참고 자료

- [Apache Hive: LanguageManual DDL (MSCK, ALTER TABLE ADD/DROP PARTITION, DROP TABLE)](https://cwiki.apache.org/confluence/display/Hive/LanguageManual+DDL)
- [Apache Hive: Managed vs. External Tables](https://cwiki.apache.org/confluence/display/Hive/Managed+vs.+External+Tables)
- [HIVE-17824: msck repair table should drop the missing partitions from metastore](https://issues.apache.org/jira/browse/HIVE-17824)
- [Spark SQL: REPAIR TABLE](https://spark.apache.org/docs/latest/sql-ref-syntax-ddl-repair-table.html)
- [Spark: Configuration (spark.sql.sources.partitionOverwriteMode)](https://spark.apache.org/docs/latest/configuration.html)
- [Amazon Athena: Partition your data](https://docs.aws.amazon.com/athena/latest/ug/partitions.html)
- [Amazon Athena: MSCK REPAIR TABLE](https://docs.aws.amazon.com/athena/latest/ug/msck-repair-table.html)
- [Amazon Athena: Partition projection](https://docs.aws.amazon.com/athena/latest/ug/partition-projection.html)
- [Amazon Athena: Supported types for partition projection](https://docs.aws.amazon.com/athena/latest/ug/partition-projection-supported-types.html)
- [AWS Glue: Using crawlers to populate the Data Catalog](https://docs.aws.amazon.com/glue/latest/dg/add-crawler.html)
- [AWS Glue: Scheduling incremental crawls](https://docs.aws.amazon.com/glue/latest/dg/incremental-crawls.html)
- [AWS Glue: Updating the schema and adding partitions from ETL jobs](https://docs.aws.amazon.com/glue/latest/dg/update-from-job.html)

## English summary

A Hive-style partition exists in two places, a directory of files and an entry in the metastore, and queries only read partitions that are registered, so a mismatch returns zero rows instead of an error. You can register partitions with ALTER TABLE ADD PARTITION, scan for them with MSCK REPAIR TABLE (Hive 3 added DROP and SYNC, while Athena only adds), let a Glue crawler or Glue ETL job do it, or skip registration in Athena with partition projection, which Spark and Redshift Spectrum ignore. Engines that write with INSERT register partitions themselves, but Spark's default static overwrite mode can delete every partition when no value is fixed. In my ad report batch, a cross-account S3 copy job ran MSCK REPAIR after each copy, so it did not need to know the path layout, at the cost of listing the whole table location on every run.

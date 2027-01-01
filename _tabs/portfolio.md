---
# the default layout is 'page'
icon: fas fa-briefcase
order: 2
title: 김승갑 포트폴리오
description: 데이터 엔지니어 김승갑의 포트폴리오. 데이터 플랫폼 설계·운영 사례와 오픈소스 기여 전체 목록.
image:
  path: /assets/img/og-profile-ko.png
  width: 1200
  height: 630
  alt: "김승갑, Data Engineering Team Lead"
---

데이터 엔지니어입니다. 10년 차 개발자이고, 그중 8년 넘게 데이터 엔지니어링을 했습니다. 현직에서는 Data Engineering Team Lead로 데이터 플랫폼 구성요소 25개를 1인 팀으로 설계·운영합니다(SigNoz 서버만 DevOps가 관리). Kafka, Flink, Iceberg, Athena, Superset으로 이어지는 파이프라인에서 생긴 문제를 끝까지 따라가 원인을 찾고, 원인이 오픈소스에 있으면 그 프로젝트에 직접 고쳐서 올립니다.

- 이메일: [seunggabi@gmail.com](mailto:seunggabi@gmail.com)
- 이력서: [한국어](/resume/) · [English](/resume-en/) · PDF [한국어](/assets/pdf/seunggabi-resume-ko.pdf?v=20261230) · [English](/assets/pdf/seunggabi-resume-en.pdf?v=20261230)
- GitHub: [seunggabi](https://github.com/seunggabi)
- LinkedIn: [seunggabi](https://www.linkedin.com/in/seunggabi/)

## 실무에서 한 일

| 분야 | 한 일 | 기술 | 글 |
|---|---|---|---|
| 결제 서비스 데이터 플랫폼 (현재) | MySQL 테이블 약 200개를 CDC로 Iceberg 레이크하우스에 3분 커밋 주기로 반영, 앱 이벤트 로그 하루 약 170만 건(Kafka·Flink), Airflow DAG 1,200여 개(DAG 팩토리 18종)와 EMR Spark 배치, Superset 대시보드 100여 개·DataHub 운영 | Debezium, Kafka Connect, Amazon MSK, Iceberg, Flink, Spark, Airflow, Athena, Superset, DataHub, Terraform | [플랫폼 지도](/posts/data-platform-map/), [로그 수집 서버](/posts/log-server-kafka-fallback/), [일회성 EMR](/posts/transient-emr-from-airflow/), [알람](/posts/data-platform-alarms/), [CDC](/posts/cdc-connectors-to-iceberg/), [Flink](/posts/flink-realtime-log-and-poi/), [개발 자동화](/posts/solo-data-team-automation/), [Airflow DAG 운영](/posts/airflow-1000-dags/) |
| 모빌리티 서비스 데이터 배치 | 모노레포와 공용 core 모듈로 배치 잡 수십 개를 통합해 신규 잡 개발 기간을 3일에서 몇 시간으로 단축, Airflow DAG 버전 관리 개선, 2천만 건을 복호화 API로 풀어 다시 저장하는 코루틴 잡, Hive·DynamoDB·S3를 오가는 Kotlin 배치 잡 | Kotlin, Airflow, Hive, DynamoDB, S3, Athena | - |
| 커머스 광고 데이터 | 광고 리포트 배치(Spark 잡과 Spring Batch), 서비스 아홉 개의 빌드·배포 구조(배포 워크플로 21개), OLAP 동기화를 Kafka 발행·구독으로 바꿔 배포 중 변경 누락 해소, 모노레포로 저장소를 하나로 합치고 core 모듈로 MySQL·Redis 설정을 공유해 서비스 3~5개가 각각 6개씩 따로 발급받던 MySQL·Redis 인스턴스를 공유 | Kotlin, Spring Boot, Spring Batch, Spark on EMR, Kafka, MySQL, GitHub Actions, Gradle | [Kafka 구독 전환](/posts/api-sync-to-kafka-subscribe/) |
| 음악·오디오 서비스 데이터 | 하루 수억 건 로그의 수집 API부터 Hive·Spark 지표 배치 수십 개, 사용자 수백만 명의 연말 결산, 대시보드까지 | Spring Boot, Kafka, Spark Streaming, Spark SQL, PySpark, Hive, ORC, HBase, MySQL, Django, Vue, Celery, Zeppelin | [수집 API](/posts/log-collection-api/), [스트리밍 적재](/posts/spark-streaming-to-hive/), [지표 배치](/posts/pyspark-indicator-batch/), [연말 결산](/posts/year-end-recap-spark/), [대시보드 API](/posts/metrics-dashboard-api/) |

## 오픈소스 기여

2018년부터 154개 저장소에 PR 322개를 보냈고 150개가 머지됐습니다. 그중 데이터 도구와 개발 도구 쪽 기여만 추렸습니다.

| 프로젝트 | 기여 | 결과 | 글 |
|---|---|---|---|
| Apache Spark | `SparkSession.builder.config(Map)` 추가. Spark 3.4.0에 포함, PySpark도 같은 API를 따라 추가 | 2022-08 머지 | [글](/posts/spark-session-config-map/) |
| Apache Iceberg | Kafka Connect id-columns 조회에 대소문자 무시 옵션 적용, 에러 메시지 보강([#19042](https://github.com/apache/iceberg/pull/19042)) | 2026-12 머지 | [글](/posts/iceberg-kafka-connect-mixed-case/) |
| Apache Superset | 데이터셋 시간 포맷에 마이크로초 epoch(`epoch_us`) 지원 추가. 엔진별 SQL, 필터, 검증까지 21개 파일 | 2026-09 머지 | [글](/posts/superset-epoch-us/) |
| Apache Superset | CSV·XLSX를 내려받을 때 사유를 받아 기존 Action Log에 남기는 설정(`REQUIRE_DOWNLOAD_REASON`). 기능 제안(SIP-230)을 쓰고 dev@ 투표를 통과시킨 뒤 구현 PR([#44499](https://github.com/apache/superset/pull/44499)) 머지 | 2026-12 머지 | [글](/posts/superset-download-reason-sip/) · [구현](/posts/superset-opt-in-setting-off/) |
| Apache Superset | MCP API 키 화면이 발급 가능한 범위만 보여 주도록 수정, 500을 400으로 | 2026-11 머지 | [글](/posts/superset-api-key-scopes/) |
| Apache Superset | master CI를 깨뜨린 import 누락과 번역 템플릿 수정 | 2026-09 머지 | [글](/posts/superset-download-reason-sip/) |
| Apache Superset | 두 PR이 엇갈려 master 린트를 깨뜨린 `redux-mock-store` import 이름 수정 | 2026-11 머지 | [글](/posts/superset-select-modal-footer/) |
| Apache Superset | ag-grid 표 pager 포커스 복구와 antd 6.7 테스트 수정([#46669](https://github.com/apache/superset/pull/46669)), 번역 템플릿의 python-format 오탐 수정([#46647](https://github.com/apache/superset/pull/46647)), 범위 필터 연쇄 초기화 테스트 정리([#46633](https://github.com/apache/superset/pull/46633)) | 2026-11 머지 | [#46669](https://github.com/apache/superset/pull/46669) |
| Apache Superset | 모달 안 Select 드롭다운이 Save 버튼을 덮지 않게 푸터까지 남은 공간을 보고 위로 열도록 수정([#46572](https://github.com/apache/superset/pull/46572)) | 2026-12 머지 | [글](/posts/superset-select-modal-footer/) |
| Apache Superset | 모달 안 멀티 셀렉트 팝업에 닫기 버튼(Done) 추가. [#46572](https://github.com/apache/superset/pull/46572)에서 분리했고, 리뷰를 거쳐 모달 안에서만 보이게 함([#46717](https://github.com/apache/superset/pull/46717)) | 2026-12 머지 | [글](/posts/superset-select-modal-footer/) |
| Apache Superset | 목록 화면 태그 칩의 이름이 길면 20자에서 고정으로 자르던 것을 칩 너비에 맞춰 말줄임표로 바꾸고, 닫기 아이콘은 잘리지 않게 이름 쪽에만 적용([#46631](https://github.com/apache/superset/pull/46631)) | 2026-12 머지 | [#46631](https://github.com/apache/superset/pull/46631) |
| Apache Superset | 목록 화면 열 너비를 끌어서 조절하는 기능([#46632](https://github.com/apache/superset/pull/46632)), 태그를 여러 개 고르고 AND로 거르는 필터([#46630](https://github.com/apache/superset/pull/46630)) | 2026-12 머지 | [#46630](https://github.com/apache/superset/pull/46630) |
| Apache Superset | 대시보드를 편집 모드에서 저장할 때 viewer 지정이 사라지던 문제 수정([#46239](https://github.com/apache/superset/pull/46239)). 같은 버그를 고치던 다른 기여자가 테스트 후 확인 | 2026-12 머지 | [글](/posts/superset-dashboard-viewers-on-save/) |
| Apache Superset | 캐시 시리즈 중 차트 메뉴에 캐시 만료 시각 표시([#47099](https://github.com/apache/superset/pull/47099)), 차트·데이터셋 설정에 캐시 timeout 0·-1 도움말([#47100](https://github.com/apache/superset/pull/47100)) | 2026-12 머지 | [#47099](https://github.com/apache/superset/pull/47099) |
| Apache Superset | 캐시 시리즈 중 대시보드 헤더에 캐시된 차트 데이터의 나이 표시([#47101](https://github.com/apache/superset/pull/47101)), IN 필터 값 순서가 달라도 같은 캐시 항목을 쓰도록 해 히트율 개선([#47102](https://github.com/apache/superset/pull/47102)), 캐시 설정을 점검하는 `superset doctor` 명령([#47120](https://github.com/apache/superset/pull/47120)), 비동기 차트 데이터 조회의 캐시 재읽기를 이벤트 로그에 `async_read_back`으로 표시([#47176](https://github.com/apache/superset/pull/47176)), 기존 캐시·쿼리 메트릭에 선택형 `chart_id` 태그([#47177](https://github.com/apache/superset/pull/47177)) | 2026-12 머지 | [#47101](https://github.com/apache/superset/pull/47101) |
| Apache Superset | 태그 엔티티 페이지에 viewer와 마지막 수정 시각 표시([#47049](https://github.com/apache/superset/pull/47049)) | 2026-12 머지 | [#47049](https://github.com/apache/superset/pull/47049) |
| Apache Superset | Celery 워커가 실행한 비동기 차트 쿼리의 소요 시간을 이벤트 로그에 기록([#47178](https://github.com/apache/superset/pull/47178)) | 2026-12 머지 | [#47178](https://github.com/apache/superset/pull/47178) |
| Apache Superset | 차트 데이터 요청의 이벤트 로그에 DB 엔진, 캐시 나이, 쿼리 시간, 행 수 기록([#47121](https://github.com/apache/superset/pull/47121)) | 2026-12 머지 | [#47121](https://github.com/apache/superset/pull/47121) |
| Apache Superset | SQL Lab에서 64비트를 넘는 정수가 JSON 파싱과 결과 표에서 자릿수를 잃지 않는지 회귀 테스트 추가([#47095](https://github.com/apache/superset/pull/47095)), 두 PR이 엇갈려 깨진 master `lint-frontend` 수정([#47110](https://github.com/apache/superset/pull/47110)) | 2026-12 머지 | [글](/posts/superset-bigint-regression-tests/) |
| Apache Superset | 불안정한 테스트 정리: hive 가짜 서버의 느린 응답([#47326](https://github.com/apache/superset/pull/47326)), TreeTable 게스트 배치 테스트([#47260](https://github.com/apache/superset/pull/47260)), teams 콜백 테스트의 잠금 해제 타이머([#47253](https://github.com/apache/superset/pull/47253)), MCP 진입점 테스트의 환경 변수 설정 순서([#47237](https://github.com/apache/superset/pull/47237)) | 2026-12 머지 | [글](/posts/superset-flaky-tests/) |
| Apache Superset | Markdown 링크가 같은 대시보드를 가리키면 앱 안에서 네이티브 필터만 갱신([#47263](https://github.com/apache/superset/pull/47263)) | 2026-12 머지 | [#47263](https://github.com/apache/superset/pull/47263) |
| Apache Superset | MCP `get_chart_performance` 도구가 차트의 실제 적용 캐시 타임아웃과 그 값이 어디서 왔는지 보고([#47185](https://github.com/apache/superset/pull/47185)) | 2026-12 머지 | [#47185](https://github.com/apache/superset/pull/47185) |
| Apache Superset | Snowflake 쿼리 비용 추정([#47179](https://github.com/apache/superset/pull/47179)) | 2026-12 머지 | [#47179](https://github.com/apache/superset/pull/47179) |
| Apache Airflow | 그리드와 그래프에서 긴 task 이름의 끝부분이 보이게 하고 전체 이름 툴팁 추가([#77649](https://github.com/apache/airflow/pull/77649)) | 2026-12 머지 | [글](/posts/airflow-long-task-names/) |
| Apache Airflow | Pools 화면이 슬롯 수 변화를 따라가도록 자동 새로고침 추가. `[api] auto_refresh_interval` 주기로 `GET /api/v2/pools`를 다시 부르고, 자동 새로고침을 끄면 멈추며, 슬롯이 하나도 쓰이지 않으면 10배 느리게 조회([#78609](https://github.com/apache/airflow/pull/78609)) | 2026-12 머지 | [글](/posts/airflow-pools-auto-refresh/) |
| Apache Airflow | `TableauOperator`에 템플릿 필드 추가. Tableau provider 4.1.0에 포함 | 2023-02 머지 | [글](/posts/airflow-tableau-template-fields/) |
| Airflow Helm 차트 | release 이름 길이 제한을 43자에서 40자로 낮춰 StatefulSet 파드 생성 실패를 막음. 차트 8.6.1에 포함 | 2022-06 머지 | [글](/posts/airflow-helm-release-name/) |
| Apache Pinot | 두 PR이 엇갈려 master의 `pinot-core` 테스트 컴파일을 깨뜨린 `GroupByWithoutOrderByQueriesTest`를 새 API(`SegmentIndexCreationDriver`)로 수정([#20543](https://github.com/apache/pinot/pull/20543)) | 2026-12 머지 | [#20543](https://github.com/apache/pinot/pull/20543) |
| Apache Pinot | `SegmentIndexCreationDriver` 이름 변경 뒤 `Sum0AggregationFunctionTest` 컴파일 수정. 머지 경합으로 깨진 master 테스트 컴파일을 복구([#20562](https://github.com/apache/pinot/pull/20562)) | 2026-12 머지 | [#20562](https://github.com/apache/pinot/pull/20562) |
| Apache Paimon | pypaimon `global_index_evaluator_test`의 같은 필드 동시성 테스트에서 sleep으로 타이밍을 맞추던 것을 barrier로 바꿔 결정적으로 수정([#11848](https://github.com/apache/paimon/pull/11848)) | 2026-12 머지 | [#11848](https://github.com/apache/paimon/pull/11848) |
| Apache Paimon | Spark 3과 Spark 4 Java 테스트 스위트가 가장 느린 CI 잡이어서 각각 잡 둘로 나눔. 모듈은 한 번씩만 실행되는지 테스트로 확인([#11860](https://github.com/apache/paimon/pull/11860)) | 2026-12 머지 | [#11860](https://github.com/apache/paimon/pull/11860) |
| Apache Paimon Rust | README와 DataFusion 크레이트 홈페이지의 죽은 링크 5건 수정. 비활성화된 Discussions 링크는 빼고, 404이던 문서 주소는 응답하는 페이지로 교체([#1708](https://github.com/apache/paimon-rust/pull/1708)) | 2026-12 머지 | [#1708](https://github.com/apache/paimon-rust/pull/1708) |
| Apache Paimon Rust | 통합 테스트 CI가 PR마다 cargo·target 캐시를 따로 저장해 10 GB 한도에서 main 캐시를 밀어내던 문제 수정. 캐시 저장은 push에서만 하게 함([#1707](https://github.com/apache/paimon-rust/pull/1707)) | 2026-12 머지 | [#1707](https://github.com/apache/paimon-rust/pull/1707) |
| Roboflow Supervision | CI에서 `pull_request` 실행이 uv 캐시를 저장하지 않게 해 PR 전용 캐시가 저장소 캐시 한도(10 GB)를 채우지 않게 함([#3286](https://github.com/roboflow/supervision/pull/3286)) | 2026-12 머지 | [글](/posts/ci-cache-limit/) |
| audb | 셔플 스트리밍에서 인덱스가 중복된 행이 버퍼에서 함께 사라지던 문제를 위치 기준 슬라이스로 수정([#610](https://github.com/audeering/audb/pull/610)) | 2026-12 머지 | [글](/posts/audb-shuffle-duplicate-index/) |
| Orca | 키가 계속 바뀌어 한 번도 적중하지 않던 모바일 웹 번들 CI 캐시를 제거([#67611](https://github.com/stablyai/orca/pull/67611)) | 2026-12 머지 | [글](/posts/ci-cache-limit/) |
| Apache Hop | PR 빌드가 Maven 캐시를 PR마다 저장해 캐시 한도(10 GB)를 넘기던 것을, PR에서는 복원만 하고 저장은 main 푸시에서만 하게 변경([#10062](https://github.com/apache/hop/pull/10062)) | 2026-12 머지 | [#10062](https://github.com/apache/hop/pull/10062) |
| ast-grep | clippy CI 캐시 키를 커밋 해시에서 `Cargo.lock` 해시로 바꾸고 main 푸시에서만 저장하게 해 PR 실행이 캐시 한도(10 GB)를 채우지 않게 함([#3185](https://github.com/ast-grep/ast-grep/pull/3185)) | 2026-12 머지 | [글](/posts/ci-cache-limit/) |
| Faiss | CI에서 ccache를 main에서만 저장하게 해 PR 실행이 PR 전용 캐시를 쓰지 않게 함. 캐시 한도(10 GB) 중 약 5 GB가 PR 캐시였음([#6091](https://github.com/facebookresearch/faiss/commit/3634d63b734440a1bc3895bae9e2293c69799fe2)). Meta가 내부에서 반영해 PR은 closed로 표시됨 | 2026-12 머지 | [#6091](https://github.com/facebookresearch/faiss/commit/3634d63b734440a1bc3895bae9e2293c69799fe2) |
| Pinpoint | maven 워크플로가 PR마다 m2(약 2.4 GB)와 node_install(113 MB) 캐시를 저장하던 것을 `actions/cache/restore`와 `actions/cache/save`로 나눠 push에서만 저장하게 함. 저장소 캐시 10.77 GB 중 7.75 GB가 PR 캐시였음([#14896](https://github.com/pinpoint-apm/pinpoint/pull/14896)) | 2026-12 머지 | [#14896](https://github.com/pinpoint-apm/pinpoint/pull/14896) |
| Apache OpenDAL | setup-java의 JDK 캐시(3.54 GB)와 Dart 바인딩 `rust/target` 캐시(2.27 GB)를 꺼서 한도(10 GB)를 넘던 Actions 캐시(11.59 GB)에서 5.8 GB 절약([#9808](https://github.com/apache/opendal/pull/9808)) | 2026-12 머지 | [#9808](https://github.com/apache/opendal/pull/9808) |
| Apache OpenDAL | `object_store`·`dav-server`·`parquet`·`unftp-sbe` 통합 README의 `dev` 문서 링크와 Lua README의 services 링크가 404여서 게시되는 rustdoc 경로와 `/services/`로 수정([#9827](https://github.com/apache/opendal/pull/9827)) | 2026-12 머지 | [#9827](https://github.com/apache/opendal/pull/9827) |
| Apache Camel | README의 404였던 A2A 프로토콜 링크와 Camel Karaf 문서 링크를 응답하는 주소로 교체([#32138](https://github.com/apache/camel/pull/32138)) | 2026-12 머지 | [#32138](https://github.com/apache/camel/pull/32138) |
| Oxc | `MAINTENANCE.md`의 Oxlint 에코시스템 CI 링크가 사라진 워크플로 파일을 가리켜 404이던 것을 `oxlint-ci.yml`로 교체([#31591](https://github.com/oxc-project/oxc/pull/31591)) | 2026-12 머지 | [#31591](https://github.com/oxc-project/oxc/pull/31591) |
| Apache XTable | Spark 검증 워크플로의 Maven 캐시를 PR마다 저장하던 것을 main에서만 저장하게 바꿔 PR 실행이 캐시 한도(10 GB)를 채우지 않게 함([#1074](https://github.com/apache/incubator-xtable/pull/1074)) | 2026-12 머지 | [#1074](https://github.com/apache/incubator-xtable/pull/1074) |
| Apache Beam | Gradle·Cargo 캐시를 PR 재실행에서도 저장하던 것을 push와 schedule에서만 저장하게 하고, tox 캐시는 그 외 이벤트에서 복원만 하게 나눠 PR 실행이 캐시 한도(10 GB)를 채우지 않게 함([#42262](https://github.com/apache/beam/pull/42262)) | 2026-12 머지 | [#42262](https://github.com/apache/beam/pull/42262) |
| Apache Kafka | 트렁크 CI의 ASF Allowlist Check가 실패하던 것을 docker/setup-qemu-action, docker/setup-buildx-action을 허용 목록에 있는 버전으로 올려 수정([#24680](https://github.com/apache/kafka/pull/24680)) | 2026-12 머지 | [#24680](https://github.com/apache/kafka/pull/24680) |
| Apache ShardingSphere ElasticJob | Maven 캐시를 PR마다 저장하던 것을 setup-java v6의 `cache-read-only`로 PR에서는 복원만 하게 바꿔 PR 실행이 캐시 한도(10 GB)를 채우지 않게 함([#2652](https://github.com/apache/shardingsphere-elasticjob/pull/2652)) | 2026-12 머지 | [#2652](https://github.com/apache/shardingsphere-elasticjob/pull/2652) |
| Rollup | 문서와 소스 주석의 React 이슈 링크가 저장소 이전으로 404가 되던 것을 새 주소로 수정([#6748](https://github.com/rollup/rollup/pull/6748)) | 2026-12 머지 | [#6748](https://github.com/rollup/rollup/pull/6748) |
| Rollup | `rollup --help`에 빠져 있던 `--bundleConfigAsCjs`, `--configPlugin`, `--configImportAttributesKey` 옵션을 도움말과 기대 출력에 추가([#6772](https://github.com/rollup/rollup/pull/6772)) | 2026-12 머지 | [#6772](https://github.com/rollup/rollup/pull/6772) |
| Apache Hudi (hudi-rs) | `avro_to_arrow` README의 DataFusion 링크가 코드 삭제로 404가 되어 마지막으로 해당 디렉터리가 있는 릴리스 태그 53.1.0으로 고정([#1304](https://github.com/apache/hudi-rs/pull/1304)) | 2026-12 머지 | [#1304](https://github.com/apache/hudi-rs/pull/1304) |
| Starship | CI의 rust-cache를 `main`과 `v1-main` 푸시에서만 저장하게(`save-if`) 해 PR 실행이 캐시 한도(10 GB)를 채우지 않게 함([#7978](https://github.com/starship/starship/pull/7978)) | 2026-12 머지 | [#7978](https://github.com/starship/starship/pull/7978) |
| 이음오피스 (IeumOffice) | CI의 test·e2e 잡을 병렬 러너로 나눔: 정적 검사 `check` 잡 분리, 단위 테스트 4분할, Playwright 3분할(`--shard`). 머지 전후 7일 실측(첫 시도 성공 80건·159건)에서 전체 소요 중앙값이 53분에서 27분으로 49% 줄어듦. 대신 실행당 러너 사용 시간(중앙값)은 41% 늘고, PR이 몰리면 대기열 때문에 최대 88분까지 걸림(이전 최대 70분)([#944](https://github.com/pblsketch/ieumoffice/pull/944)) | 2026-12 머지 | [#944](https://github.com/pblsketch/ieumoffice/pull/944) |
| Apache GraphAr (incubating) | README의 벤치마크 노트가 가리키던 Acero 문서 링크(`streaming_execution.html`)가 404여서 이동한 `acero/overview.html`로 교체([#1080](https://github.com/apache/incubator-graphar/pull/1080)) | 2026-12 머지 | [#1080](https://github.com/apache/incubator-graphar/pull/1080) |
| Apache GraphAr (incubating) | C++ ccache를 PR 실행마다 새로 저장하던 것을 main 푸시에서만 저장하게 바꿔 PR 전용 캐시가 한도(10 GB) 중 6.5 GB를 차지하던 문제 해소([#1079](https://github.com/apache/incubator-graphar/pull/1079)) | 2026-12 머지 | [#1079](https://github.com/apache/incubator-graphar/pull/1079) |
| UnoCSS | `packages-presets/reset` README의 라이선스 링크가 404이던 `./LICENSE`를 실제 파일 `LICENSE.md`로 수정([#5581](https://github.com/unocss/unocss/pull/5581)) | 2026-12 머지 | [#5581](https://github.com/unocss/unocss/pull/5581) |
| Mermaid | README의 로고와 책 배너 이미지, 문서 링크가 문서 이동 뒤 404여서 `packages/docs` 경로로 고치고 대체 페이지가 없는 배너 링크와 Tutorials 링크는 제거([#9431](https://github.com/mermaid-js/mermaid/pull/9431)) | 2026-12 머지 | [#9431](https://github.com/mermaid-js/mermaid/pull/9431) |
| Apache IoTDB | `README_ZH.md` 앞쪽 CI 배지 2개가 삭제된 워크플로(`main-unix.yml`, `main-win.yml`)를 가리켜 404여서 `README.md`와 같은 `Unit-Test`·`codecov` 배지로 교체([#19697](https://github.com/apache/iotdb/pull/19697)) | 2026-12 머지 | [#19697](https://github.com/apache/iotdb/pull/19697) |
| Apache SkyWalking | trace 데이터 프로토콜 문서(`trace-data-protocol-v3.md`)의 404 링크 2건을 현재 위치로 교체([#14327](https://github.com/apache/skywalking/pull/14327)) | 2026-12 머지 | [#14327](https://github.com/apache/skywalking/pull/14327) |
| Apache brpc | 문서(`docs/en/overview.md`, `docs/cn/overview.md`)의 HTTP/2 스펙 링크(`http2.github.io/http2-spec`)가 404여서 RFC 9113 페이지(`httpwg.org/specs/rfc9113.html`)로 교체([#3823](https://github.com/apache/brpc/pull/3823)). 별도로 CI 빌드 캐시(ccache, Bazel)를 master push에서만 저장하고 PR에서는 복원만 하게 바꿈. PR 3개가 캐시 10.10 GB를 차지하던 것을 막음([#3822](https://github.com/apache/brpc/pull/3822)) | 2026-12 머지 | [#3823](https://github.com/apache/brpc/pull/3823), [#3822](https://github.com/apache/brpc/pull/3822) |
| Apache Druid | README 링크 3건 정리: 사라진 CodeQL Config 워크플로 배지 행 삭제, 404이던 `querying/querying.html` 링크를 `querying/`로, `druid-website-src`의 `_data` 경로를 `data`로 수정([#21222](https://github.com/apache/druid/pull/21222)) | 2026-12 머지 | [#21222](https://github.com/apache/druid/pull/21222) |
| Bacon | README의 `bacon --path ../broot` 예시가 이미 제거된 `--path` 옵션을 쓰고 있어 `--project`로 수정([#476](https://github.com/Canop/bacon/pull/476)) | 2026-12 머지 | [#476](https://github.com/Canop/bacon/pull/476) |
| Delta Lake (delta-rs) | Python 문서에서 `DeltaTable`에 없는 메서드(`load_version`, `load_with_datetime`, `files`)를 실제 공개 메서드(`load_as_version`, `file_uris`)로 수정([#5231](https://github.com/delta-io/delta-rs/pull/5231)) | 2026-12 머지 | [#5231](https://github.com/delta-io/delta-rs/pull/5231) |
| PyAthena | Athena 복합 타입(MAP, ARRAY, STRUCT) 값이 NULL로 사라지던 문제 수정. 리뷰를 거쳐 "완전히 파싱하거나 원본 그대로" 규칙으로 정리 | 2026-09 머지 | [글](/posts/pyathena-complex-types/) |
| oh-my-claudecode | Claude Code 플러그인 HUD에 git 저장소·브랜치 표시([#258](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/258))와 버전·업데이트 알림([#527](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/527)) 추가, 설치 스킬이 이미 별을 누른 사용자에게는 묻지 않도록 수정([#803](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/803)), HUD 값을 `label:[value]`로 그려 더블클릭으로 값만 복사([#5307](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/5307)), lint·경로 게이트 CI 잡을 Node 20에서 24로 옮겨 `npm ci` 약 60초를 10초 안쪽으로 단축([#5353](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/5353)) | 2026-02, 2026-12 머지 | [글](/posts/oh-my-claudecode-prs/) |
| 이음오피스 (IeumOffice) | #944의 후속으로 CI를 더 단축: 빌드 16개를 4개씩 동시에 실행, 테스트 조각 배분 갱신, 모바일 Rust 캐시는 main에서만 저장. 포크에서 한 번씩 실행해 비교했을 때 가장 느린 작업이 26.6분에서 23.6분으로 줄어듦([#1130](https://github.com/pblsketch/ieumoffice/pull/1130)) | 2026-12 머지 | [#1130](https://github.com/pblsketch/ieumoffice/pull/1130) |

진행 중인 제안도 있습니다.

| 프로젝트 | 내용 | 상태 | 글 |
|---|---|---|---|
| Iceberg Kafka Connect | 대소문자 섞인 이름에서 싱크 태스크가 NPE로 죽던 문제 분석과 수정안. 위 #19042로 이어짐 | 저장소 이관으로 닫힘 | [글](/posts/iceberg-kafka-connect-mixed-case/) |
| Apache Airflow | `max_active_runs=1`·`depends_on_past` DAG가 멈추는 문제 수정: 다중 스케줄러에서 DAG 행 잠금([#77604](https://github.com/apache/airflow/pull/77604)). 정렬 때문에 멈추는 다른 원인은 [#64109](https://github.com/apache/airflow/pull/64109)에 재현 테스트와 함께 코멘트 | draft | [글](/posts/airflow-max-active-runs-deadlock/) |
| Apache Superset | 캐시 시리즈 나머지: 차트 속성에 최근 7일 캐시 사용 통계([#47103](https://github.com/apache/superset/pull/47103)) | draft | [#47103](https://github.com/apache/superset/pull/47103) |
| Apache Superset | `superset doctor` 확장(SIP [#47258](https://github.com/apache/superset/issues/47258), 투표 중): 캐시 백엔드·timeout·정리 설정 점검([#47181](https://github.com/apache/superset/pull/47181)), 차트 데이터 로그로 피할 수 있는 캐시 미스에 엔진 시간을 많이 쓰는 차트 찾기([#47182](https://github.com/apache/superset/pull/47182)), 관리자 Doctor 화면·REST API·내보내기([#47183](https://github.com/apache/superset/pull/47183)), 제안한 `cache_timeout` 적용과 되돌리기([#47184](https://github.com/apache/superset/pull/47184)), 데이터셋·차트·DB 정의에서 사용자별 캐시 키를 만드는 설정 점검([#47188](https://github.com/apache/superset/pull/47188)), 적용한 변경의 전후 같은 길이 구간을 비교해 효과 측정([#47202](https://github.com/apache/superset/pull/47202)) | draft, SIP 투표 전까지 | [#47181](https://github.com/apache/superset/pull/47181) |
| IntelliJ Platform | JetBrains가 만들고 있는 `.analysisignore` 매처에 `!` 부정, 문자 클래스, 이스케이프 추가(IJPL-252267) | 리뷰 대기 | [#3804](https://github.com/JetBrains/intellij-community/pull/3804) |
| Apache Airflow | DAG 목록에서 태그와 검색어로 DAG를 제외하는 필터(`exclude_tags`, `-` 접두 검색어, [#77622](https://github.com/apache/airflow/pull/77622)) | 리뷰 대기 | [글](/posts/airflow-dag-list-exclude/) |
| Apache Flink | `flink run`, `flink info`가 원격 URI(`s3://`, `hdfs://` 등)의 잡 JAR를 받아 캐시하도록([#30140](https://github.com/apache/flink/pull/30140), FLINK-6405). dev@ 논의 중 | 논의 중 | [글](/posts/flink-cli-remote-jar/) |
| AWS EMR TCO 시뮬레이터 | YARN 작업 기록 수집 스크립트가 활성 EMR 클러스터를 모두 돌도록 | 리뷰 없이 닫음 | [글](/posts/emr-yarn-log-collector/) |

## 사이드 프로젝트

| 프로젝트 | 내용 | 기술 |
|---|---|---|
| [agent9s](https://github.com/seunggabi/agent9s) | Claude Code·Codex 세션을 k9s처럼 한 화면에서 보고 관리하는 터미널 UI. 옛 이름 claude-dashboard, Homebrew로 배포, v0.29.0 | Go, Bubble Tea, tmux ([글](/posts/claude-dashboard/)) |
| [Agent Tabs](https://github.com/seunggabi/jetbrains-agent-tabs) | 프로젝트마다 Claude Code 에이전트를 돌리는 JetBrains IDE 창 탭에 브랜치와 에이전트 상태(⏳/❓/✓)를 띄우고, 탭 정렬·단축키·Project Tabs 패널·idle 프로젝트 잠재우기를 더한 플러그인. 옛 이름 Branch Tab Title, JetBrains Marketplace 등록, v1.6.2 | Java, IntelliJ Platform, tmux ([글](/posts/agent-tabs/)) |
| [Index Ignore](https://github.com/seunggabi/jetbrains-index-ignore) | 프로젝트 루트의 `.indexignore`(`.gitignore` 문법) 파일로 인덱싱에서 뺄 폴더를 정하는 JetBrains IDE 플러그인. `.iml`을 건드리지 않고 exclude policy로 적용하고, JetBrains가 만들고 있는 `.analysisignore`도 함께 읽는다. [JetBrains Marketplace](https://plugins.jetbrains.com/plugin/37071-index-ignore) 공개, v0.3.0 | Java, IntelliJ Platform ([글](/posts/jetbrains-index-ignore/)) |
| [agent-kakao](https://github.com/seunggabi/agent-kakao) | AI 에이전트가 카카오톡 데스크톱 앱(Windows, macOS)으로 메시지를 읽고 보내는 CLI·MCP 서버. 허용 목록, 전송 제한, 확인 못 하면 누르지 않고 멈추는 픽셀 메뉴 인식, 접근성 트리 없는 Windows 앱에서 말풍선 색·4배 OCR로 인용 답장과 공감(v1.5.0), Windows·macOS CI, 6개 언어 README, 실험 기능 `login`·`listen`(외부 기여 머지). v1.8.0 | Python, Win32, Windows OCR, macOS Accessibility, MCP ([글](/posts/agent-kakao/), [답장·공감 글](/posts/agent-kakao-windows-reply-react/), [안전장치 글](/posts/agent-kakao-safety/)) |
| [Image Text](https://github.com/seunggabi/chrome-image-text) | 웹 페이지 이미지 속 글자를 macOS Live Text처럼 드래그해 선택하고 복사하는 Chromium 확장. OCR은 native messaging host로 기기 안에서만 돌리고(macOS Apple Vision, Windows `Windows.Media.Ocr`), 인식한 글자는 확장 출처 프레임에만 두어 페이지 스크립트가 읽지 못한다. Windows는 실험적, v1.0.2 | JavaScript, Manifest V3, Swift, PowerShell ([글](/posts/image-text/)) |
| [Viewed Marker](https://github.com/seunggabi/chrome-viewed-marker) | GitHub PR·이슈 목록과 상세 페이지의 제목 앞에 나만 보이는 Viewed 체크박스를 붙이는 브라우저 확장. 표시는 `chrome.storage.local`에만 저장하고 네트워크 요청이 없으며 권한은 `storage` 하나다. [Chrome Web Store](https://chromewebstore.google.com/detail/viewed-marker/ibakfebicgfaibgmfjcdmmjbcignodjj), [Whale Store](https://store.whale.naver.com/detail/bpapdopeeonajpbkcmaadgfkhihijcol) 공개, v0.1.2 | JavaScript, Manifest V3 ([글](/posts/viewed-marker/)) |
| [mac-ops](https://github.com/seunggabi/mac-ops) | launchd가 매시간 오래된 캐시, 임시 파일, 로그를 정리하는 macOS CLI. 지운 것은 자체 휴지통에 72시간 두어 항목별, 실행별로 되돌리고, 위험한 정리는 보고만 한다. Homebrew 배포, v2.0.1 | zsh, launchd, MCP ([글](/posts/mac-ops-and-mac-optimize/)) |
| [mac-optimize](https://github.com/seunggabi/mac-optimize) | Mac을 진단하고 다섯 에이전트가 병렬로 점검한 뒤, 사람이 고른 것만 정리하고 전후 리포트를 내는 Claude Code 스킬. 파괴적인 명령은 가드 훅이 막는다 | Claude Code, Python ([글](/posts/mac-ops-and-mac-optimize/)) |
| [cron-manager](https://github.com/seunggabi/cron-manager) | crontab을 GUI로 다루는 Electron 앱. 쓰기 전 백업, 실행 잠금 | TypeScript, Electron ([글](/posts/cron-manager/)) |
| 웨일 브라우저 확장 3종 | auto-skip(광고 건너뛰기), auto-refresh(자동 새로고침), clip-history(클립보드 기록). 누적 사용자 6만 명 이상(2024-11 기준: 51,497명, 6,246명, 3,053명) | JavaScript, 웨일 확장 |

## 다루는 기술

| 분야 | 기술 |
|---|---|
| 수집·스트리밍 | Kafka, Kafka Connect, Debezium, Amazon MSK, Flink, Spark Streaming, Avro |
| 저장·쿼리 | Spark, Hive, Iceberg, S3 Tables, Parquet, ORC, HDFS, Athena, Trino, MySQL, Redis |
| 오케스트레이션·카탈로그 | Airflow, DataHub |
| 시각화 | Superset, Tableau, Zeppelin |
| 인프라 | Kubernetes, Helm, Docker, Terraform, AWS (EMR, MSK, S3, Athena, Lambda, Lake Formation), GitHub Actions, Datadog |
| 언어 | Python, Java, Scala, Kotlin, Go, TypeScript, SQL |

## 기술 개념 정리

실무 글과 오픈소스 기여에서 다룬 개념을 공식 문서 기준으로 다시 정리했습니다.

{% assign concept_posts = site.tags.concept | sort: "date" %}
{% for p in concept_posts %}
- [{{ p.title }}]({{ p.url | relative_url }})
{% endfor %}

## 시스템 디자인

자주 나오는 데이터 시스템 문제를 요구사항, 규모 계산, 구조, 장애 대응 순서로 풀었습니다.

{% assign design_posts = site.tags["system-design"] | sort: "date" %}
{% for p in design_posts %}
- [{{ p.title }}]({{ p.url | relative_url }})
{% endfor %}

---
# the default layout is 'page'
icon: fas fa-file-lines
order: 1
title: Resume
---

<style>
@media print {
  #sidebar, #topbar-wrapper, #panel-wrapper, footer, #search-result-wrapper, .post-tail-wrapper, #back-to-top, #music-extra, #music-btn, #music-nudge { display: none !important; }
  #main-wrapper, #main-wrapper > .container { margin: 0 !important; padding: 0 !important; max-width: 100% !important; }
  body { font-size: 11px; }
  h1, h2 { margin-top: 0.6em !important; }
}
</style>

**김승갑 (Seunggab Kim)** · Data Engineering Team Lead<br>
seunggabi@gmail.com · [LinkedIn](https://www.linkedin.com/in/seunggabi/) · [GitHub](https://github.com/seunggabi) · [Blog](https://seunggabi.github.io/) · [English](/resume-en/) · [PDF](/assets/pdf/seunggabi-resume-ko.pdf?v=20261218r20)

CDC부터 스트리밍, 레이크하우스까지 데이터 플랫폼을 설계·운영하는 데이터 엔지니어입니다. 10년 차 개발자이고, 그중 8년 넘게 데이터 엔지니어링을 했습니다. 현직에서는 데이터 플랫폼 전체를 단독으로 설계·운영합니다. 문제의 원인이 오픈소스에 있으면 업스트림에 직접 고쳐서 올리고, Apache Superset에 32건, Apache Spark·Airflow에도 머지됐습니다. 2018년부터 134개 저장소에 PR 235개를 보내 103개가 머지됐습니다.

## 경력

**오렌지스퀘어 (WOWPASS)** · Data Engineering Team Lead (데이터 플랫폼 단독 담당) · 2023.10 – 현재
- 수집·전송·저장·처리·서빙·관측·CI까지 데이터 플랫폼 구성요소 25개를 1인으로 설계·운영 ([플랫폼 지도](/posts/data-platform-map/))
- **CDC 파이프라인**: 운영 MySQL 테이블 197개의 변경분을 Debezium과 MSK Connect로 받아 Iceberg 레이크하우스(S3 Tables)에 3분 커밋 주기로 반영하는 CDC 파이프라인을 설계·운영해, 데이터 반영 주기를 1시간에서 3분으로 줄이고 분석 쿼리를 운영 DB에서 분리. 구성은 토픽당 파티션 6개·복제 3, Parquet zstd, 목표 파일 128MB
- **스트리밍·앱 이벤트 로그**: Kafka·Flink 스트리밍과 Avro·Schema Registry 기반 앱 이벤트 로그 파이프라인 구축(하루 약 170만 건, 프로듀서 acks=all·idempotence·lz4)
- **Flink 잡**: Flink 2.1(Java 21) 잡 2종 개발·운영: 실시간 로그를 Kafka에서 읽어 Iceberg에 적재하는 잡, Google Places API를 비동기로 호출해 가맹점 위치를 매칭하는 잡(AsyncDataStream, 체크포인트 1분). Docker 기반 dev·prd 배포 스크립트와 가이드를 쓰고 prd 장애(보안그룹 누락)를 해결
- **배치 운영**: Airflow DAG 1,300여 개(표준 DAG 팩토리 18종, SQL 잡 약 6,000개)와 EMR Spark 배치 운영, MSK·EMR 알람 6종을 Terraform 모듈로 관리해 장애를 발생 즉시 감지
- **카탈로그·대시보드**: DataHub 카탈로그 도입, 사내 KPI 대시보드 개발, Athena 위 Superset 운영 참여(대시보드 100여 개, 사용자 약 50명)
- **외부 연동·개발 자동화**: 외부 결제·교통카드 연동 서버 API 개발, GitHub Actions 26개로 리뷰·릴리스 승격·의존성 감사 등 개발 프로세스 자동화

**티맵모빌리티** · Data Engineer · 2022.10 – 2023.10
- 모노 레포와 공용 core 모듈 도입을 제안하고 적용해 배치 잡 수십 개를 통합, 신규 잡 개발 기간을 3일에서 몇 시간으로 단축. Airflow DAG를 저장소 기반으로 버전 관리
- EMR 비용 40% 절감: 온디맨드 인스턴스를 스팟으로 교체하고 Spark dynamic allocation 적용, 파티셔닝·파티션 프루닝·병렬성 조정·스몰 파일 축소로 쿼리 시간과 자원 사용량을 줄임. 배치 작업은 SQL 기반 DAG로 자동화
- Kotlin 배치 잡: 2천만 건 데이터를 복호화 API로 풀어 다시 저장(코루틴), Hive→DynamoDB 적재, JSON→Hive 적재, 쿼리 결과 S3 추출, S3 버전 복구, SQL 결과 Slack 알림

**버킷플레이스 (오늘의집)** · Data Engineer · 2022.04 – 2022.10
- 광고 리포트 배치를 Spark 잡과 Spring Batch로 나눠 집계, Kotlin·Spring Boot 서비스의 빌드·배포 구조
- OLAP 데이터 동기화를 API 호출에서 Kafka 비동기 방식으로 전환해 동기화 장애 0건
- 모노레포 도입을 제안해 적용: 서비스별 저장소를 하나로 합치고 GitHub 이슈·PR 템플릿으로 작업 흐름을 통일. 서비스 3~5개가 각각 6개씩(환경 3개 × MySQL·Redis) 따로 발급받던 인스턴스를 core 모듈로 공유
- Spring Config Server 구성, 글로벌 로그 스키마 설계 참여

**NAVER** · 2016.12 – 2022.04
- Data Engineering TL (2021.04 – 2022.04): 6명 팀에서 기술 리드(TL)로 한국·일본 서비스의 글로벌 로그 시스템(하루 수억 건)과 글로벌 대시보드 10여 종 과제 리드, NAVER TV 개인화 API
- Data Engineer (Back End 포함, 2018.10 – 2021.04): 음악 서비스(VIBE·LINE MUSIC·NOW) 글로벌 로그 시스템(하루 수억 건)을 KR·JP·NOW로 확장 ([글](/posts/log-collection-api/)), Spark Streaming으로 HDFS 적재 ([글](/posts/spark-streaming-to-hive/)), Spark·Hive 지표 배치 수십 개 ([글](/posts/pyspark-indicator-batch/)), 사용자 수백만 명의 연말 결산 데이터 ([글](/posts/year-end-recap-spark/))
- 같은 기간 HBase 개인화 API와 Django 대시보드를 만들고, 노래방·내돈내듣 차트 신설과 LINE MUSIC 비디오 추천 개인화에 참여
- Front End Developer (2016.12 – 2018.09): 블로그·포스트 스마트에디터 컴포넌트(React·MobX)

## 오픈소스

2018년부터 134개 저장소에 PR 235개를 보냈고 103개가 머지됐습니다.

- **Apache Superset** (머지 32건): 데이터셋 시간 포맷 `epoch_us` ([글](/posts/superset-epoch-us/)), MCP API 키 발급 범위 제한 ([글](/posts/superset-api-key-scopes/)), 모달 드롭다운 겹침 수정과 모달 안 멀티 셀렉트 Done 버튼 ([글](/posts/superset-select-modal-footer/)), 태그 칩 말줄임, 목록 열 너비 조절, 태그 다중 선택 필터, 태그 엔티티 페이지 viewer·수정 시각 표시, 차트 캐시 만료 시각 표시, 대시보드 캐시 데이터 나이 표시, IN 필터 캐시 키 정규화, `superset doctor` 캐시 점검 명령, 비동기 조회 이벤트 로그 표시, 비동기 차트 쿼리 소요 시간 이벤트 로그 기록, 차트 데이터 이벤트 로그에 DB 엔진·캐시 나이·쿼리 시간·행 수 기록, 캐시·쿼리 메트릭에 선택형 `chart_id` 태그, 대시보드 저장 시 viewer 유지, Markdown 링크가 같은 대시보드를 가리킬 때 앱 안에서 네이티브 필터만 갱신, MCP `get_chart_performance` 도구로 차트의 적용 캐시 타임아웃과 출처 확인, CI 수정. 다운로드 사유 기록 기능을 SIP-230으로 제안해 투표 통과 후 머지 ([글](/posts/superset-download-reason-sip/))
- **Apache Spark**: `SparkSession.builder.config(Map)` 추가, 3.4.0 포함 ([글](/posts/spark-session-config-map/))
- **Apache Airflow**: `TableauOperator` 템플릿 필드 ([글](/posts/airflow-tableau-template-fields/)), Helm 차트 release 이름 길이 수정 ([글](/posts/airflow-helm-release-name/)), UI의 긴 task 이름 표시 수정 ([글](/posts/airflow-long-task-names/)), Pools 화면 자동 새로고침 ([#78609](https://github.com/apache/airflow/pull/78609))
- **PyAthena**: Athena 복합 타입 파싱 수정 ([글](/posts/pyathena-complex-types/))
- **Apache Pinot**: master의 `pinot-core` 테스트 컴파일 깨짐 수정 ([#20543](https://github.com/apache/pinot/pull/20543), [#20562](https://github.com/apache/pinot/pull/20562))
- **Apache Paimon**: pypaimon 동시성 테스트의 sleep을 barrier로 바꿔 불안정한 테스트 수정 ([#11848](https://github.com/apache/paimon/pull/11848)), 느린 Spark 3·4 Java CI 스위트를 잡 둘씩으로 나눔 ([#11860](https://github.com/apache/paimon/pull/11860))
- **Roboflow Supervision**: `pull_request` 실행이 uv 캐시를 저장하지 않게 해 CI 캐시 한도 절약 ([#3286](https://github.com/roboflow/supervision/pull/3286))
- **audb**: 셔플 스트리밍에서 중복 인덱스 행이 사라지던 문제 수정 ([#610](https://github.com/audeering/audb/pull/610))
- **Orca**: 적중이 없던 모바일 웹 번들 CI 캐시 제거 ([#67611](https://github.com/stablyai/orca/pull/67611))
- **Apache Hop**: PR 빌드가 Maven 캐시를 PR마다 저장하던 것을 복원만 하고 main 푸시에서만 저장하게 해 CI 캐시 한도 절약 ([#10062](https://github.com/apache/hop/pull/10062))
- **oh-my-claudecode**: lint·경로 게이트 CI 잡을 Node 20에서 24로 옮겨 `npm ci`가 캐시 적중에도 약 60초 걸리던 것을 10초 안쪽으로 단축, 실행당 러너 약 3.5분 절약 ([#5353](https://github.com/Yeachan-Heo/oh-my-claudecode/pull/5353))
- **ast-grep**: clippy CI 캐시 키를 `Cargo.lock` 해시로 바꾸고 main에서만 저장해 CI 캐시 한도 절약 ([#3185](https://github.com/ast-grep/ast-grep/pull/3185))
- **Faiss**: CI ccache를 main에서만 저장하게 해 PR 전용 캐시가 한도(10 GB)의 절반을 쓰던 것을 막음 ([#6091](https://github.com/facebookresearch/faiss/commit/3634d63b734440a1bc3895bae9e2293c69799fe2))
- **Pinpoint**: maven 워크플로가 PR마다 m2(약 2.4 GB)·node_install 캐시를 저장하던 것을 push에서만 저장하게 해 PR 전용 캐시가 한도를 채우지 않게 함 ([#14896](https://github.com/pinpoint-apm/pinpoint/pull/14896))
- **Apache OpenDAL**: setup-java의 JDK 캐시와 Dart 바인딩 target 캐시를 꺼서 10 GB 한도를 넘던 Actions 캐시(11.59 GB)에서 5.8 GB 절약 ([#9808](https://github.com/apache/opendal/pull/9808))
- **Apache OpenDAL**: 통합 README 4개의 `dev` 문서 링크와 Lua README의 services 링크가 404이던 것을 올바른 경로로 수정 ([#9827](https://github.com/apache/opendal/pull/9827))
- **Apache XTable**: Spark 검증 워크플로가 PR마다 Maven 캐시를 저장해 10 GB 한도를 넘기던 것을 main에서만 저장하게 변경 ([#1074](https://github.com/apache/incubator-xtable/pull/1074))
- **Apache Beam**: Gradle·Cargo 캐시를 PR 재실행에서도 저장하던 것을 push와 schedule에서만 저장하게 하고 tox 캐시는 그 외에는 복원만 하게 분리해, PR 실행이 캐시 한도(10 GB)를 채우지 않게 함 ([#42262](https://github.com/apache/beam/pull/42262))
- **Apache Kafka**: 트렁크 CI의 ASF Allowlist Check 실패를 docker setup-qemu·setup-buildx 액션을 허용 목록 버전으로 올려 수정 ([#24680](https://github.com/apache/kafka/pull/24680))
- **Apache ShardingSphere ElasticJob**: Maven 캐시를 PR에서는 복원만 하도록 setup-java v6 `cache-read-only`로 바꿔 PR 실행이 10 GB 한도를 채우지 않게 함 ([#2652](https://github.com/apache/shardingsphere-elasticjob/pull/2652))
- **Rollup**: 문서와 소스 주석의 이전된 React 이슈 링크 수정 ([#6748](https://github.com/rollup/rollup/pull/6748))
- **Rollup**: `rollup --help`에 빠진 설정 파일 옵션 3개(`--bundleConfigAsCjs`, `--configPlugin`, `--configImportAttributesKey`) 추가 ([#6772](https://github.com/rollup/rollup/pull/6772))
- **Apache Hudi (hudi-rs)**: `avro_to_arrow` README의 DataFusion 링크가 404이던 것을 마지막으로 해당 코드가 있는 릴리스 태그 53.1.0으로 고정 ([#1304](https://github.com/apache/hudi-rs/pull/1304))
- **Starship**: CI의 rust-cache를 `main`과 `v1-main` 푸시에서만 저장하게(`save-if`) 해 PR 실행이 캐시 한도(10 GB)를 채우지 않게 함 ([#7978](https://github.com/starship/starship/pull/7978))
- **이음오피스 (IeumOffice)**: CI의 test·e2e 잡을 병렬 러너로 분할해(검사 잡 분리, 단위 테스트 4분할, Playwright 3분할) 포크 실행 기준 전체 소요를 66분에서 25분으로 단축 ([#944](https://github.com/pblsketch/ieumoffice/pull/944))
- **Apache GraphAr (incubating)**: README 벤치마크 노트의 Acero 문서 링크가 404이던 것을 이동한 `acero/overview.html`로 교체 ([#1080](https://github.com/apache/incubator-graphar/pull/1080))
- **Apache GraphAr (incubating)**: C++ ccache를 PR마다 저장하던 것을 main 푸시에서만 저장하게 변경, PR 전용 캐시가 한도(10 GB) 중 6.5 GB 차지 ([#1079](https://github.com/apache/incubator-graphar/pull/1079))
- **UnoCSS**: `reset` 프리셋 README의 404이던 라이선스 링크를 `LICENSE.md`로 수정 ([#5581](https://github.com/unocss/unocss/pull/5581))
- **Mermaid**: 문서 이동 뒤 404이던 README 로고·책 배너 이미지와 문서 링크를 `packages/docs` 경로로 고치고, 대체 페이지가 없는 링크는 제거 ([#9431](https://github.com/mermaid-js/mermaid/pull/9431))
- **Apache IoTDB**: `README_ZH.md`의 CI 배지 2개가 삭제된 워크플로를 가리켜 404이던 것을 `README.md`와 같은 `Unit-Test`·`codecov` 배지로 교체 ([#19697](https://github.com/apache/iotdb/pull/19697))
- **Apache SkyWalking**: trace 데이터 프로토콜 문서의 404 링크 2건을 현재 위치로 교체 ([#14327](https://github.com/apache/skywalking/pull/14327))
- **Apache Camel**: README의 404였던 A2A 프로토콜 링크와 Camel Karaf 문서 링크를 응답하는 주소로 교체 ([#32138](https://github.com/apache/camel/pull/32138))
- **Oxc**: `MAINTENANCE.md`의 Oxlint 에코시스템 CI 링크를 404이던 `ci.yml`에서 `oxlint-ci.yml`로 교체 ([#31591](https://github.com/oxc-project/oxc/pull/31591))
- **Apache Paimon Rust**: README와 DataFusion 크레이트 홈페이지의 죽은 링크 5건 수정 ([#1708](https://github.com/apache/paimon-rust/pull/1708))
- **Apache Paimon Rust**: 통합 테스트 CI의 캐시 저장을 push에서만 하게 바꿔 PR 캐시가 main 캐시를 밀어내지 않게 함 ([#1707](https://github.com/apache/paimon-rust/pull/1707))
- **Apache brpc**: 문서의 HTTP/2 스펙 링크가 404이던 것을 RFC 9113 페이지로 교체 ([#3823](https://github.com/apache/brpc/pull/3823)), CI 빌드 캐시를 master push에서만 저장하고 PR에서는 복원만 하게 변경 ([#3822](https://github.com/apache/brpc/pull/3822))
- **Apache Druid**: README의 죽은 링크 3건 정리: 삭제된 CodeQL Config 배지 행 제거, 404이던 쿼리 문서 링크와 website-src `_data` 경로 수정 ([#21222](https://github.com/apache/druid/pull/21222))
- **Bacon**: README의 `--path` 예시를 제거된 옵션 대신 `--project`로 수정 ([#476](https://github.com/Canop/bacon/pull/476))
- **delta-rs**: Python 문서의 존재하지 않는 메서드 이름을 실제 공개 메서드로 수정 ([#5231](https://github.com/delta-io/delta-rs/pull/5231))
- 리뷰 중: **Apache Flink** `flink run`이 S3 등 원격 URI의 잡 JAR를 받아 캐시 (FLINK-6405, 2017년 이슈) ([글](/posts/flink-cli-remote-jar/)) · **Apache Airflow** 스케줄러 멈춤 수정 2건 ([글](/posts/airflow-max-active-runs-deadlock/)), DAG 목록 제외 필터 ([글](/posts/airflow-dag-list-exclude/)) · **Apache Iceberg** Kafka Connect `id-columns` 대소문자 처리 · **Apache Superset** 캐시 사용 통계, `superset doctor` 확장(SIP #47258 투표 중, 관리자 Doctor 화면, `cache_timeout` 적용·되돌리기), Markdown 링크 필터 갱신, Snowflake 쿼리 비용 추정, MCP 차트 성능 도구

## 사이드 프로젝트·글

- [claude-dashboard](https://github.com/seunggabi/claude-dashboard): Claude Code 세션을 k9s처럼 관리하는 터미널 UI (Go, Bubble Tea, tmux), Homebrew 배포, GitHub 별 40개
- [cron-manager](https://github.com/seunggabi/cron-manager): crontab GUI 데스크톱 앱 (Electron, React, TypeScript), 쓰기 전 자동 백업
- [agent-kakao](https://github.com/seunggabi/agent-kakao): AI 에이전트가 카카오톡 데스크톱 앱(Windows·macOS)으로 메시지를 읽고 보내는 CLI·MCP 서버 (Python, MCP), 허용 목록·전송 제한, GitHub 별 32개
- [Agent Tabs](https://plugins.jetbrains.com/plugin/37068-agent-tabs): JetBrains IDE 창 탭에 git 브랜치와 Claude Code 에이전트 상태 표시, 탭 정렬·idle 프로젝트 잠재우기 (Java, IntelliJ Platform), JetBrains Marketplace 공개
- [Index Ignore](https://github.com/seunggabi/jetbrains-index-ignore): `.gitignore` 문법의 `.indexignore` 파일로 인덱싱 제외 폴더를 정하는 JetBrains IDE 플러그인 (Java, IntelliJ Platform), 같은 기능인 내장 `.analysisignore` 매처 개선 PR을 intellij-community에 보냄
- [mac-ops](https://github.com/seunggabi/mac-ops): 지운 파일을 72시간 안에 되돌릴 수 있는 macOS 자동 정리 CLI (zsh, launchd), Homebrew 배포. 병렬 에이전트로 점검하는 Claude Code 스킬 [mac-optimize](https://github.com/seunggabi/mac-optimize)와 함께 공개
- 웨일 브라우저 확장 3종(auto-skip, auto-refresh, clip-history): 광고 건너뛰기·자동 새로고침·클립보드 기록, 누적 사용자 6만 명 이상(2024-11 기준)
- [기술 블로그](/) 140편 이상: CDC, Kafka Connect, Iceberg, Flink·Spark 내부 동작, 시스템 디자인

## 기술

| 분야 | 기술 |
|---|---|
| 수집·스트리밍 | Kafka, Kafka Connect, Debezium, Amazon MSK, Flink, Spark Streaming, Avro |
| 저장·쿼리 | Iceberg, S3 Tables, Parquet, HDFS, Hive, Spark SQL, Athena, Presto·Trino, MySQL, HBase, Redis |
| 배치·오케스트레이션 | Spark, Airflow, EMR, Spring Batch |
| 서빙·거버넌스 | Superset, DataHub, Spring Boot, Django |
| 언어·인프라 | Kotlin, Java, Python, Go, TypeScript, SQL · AWS, Terraform, Docker, Kubernetes(Helm), GitHub Actions |

## 학력·자격

명지대학교 컴퓨터공학 학사 (학점 4.18/4.5) · 투자자산운용사(2025), 정보처리기사(2016), OCP 11g Administration(2016), 리눅스마스터 2급(2013), 전산회계 2급(2010) · 초등학교 6학년부터 중학교 3학년까지 IT 자격증 8개 취득(2004–2007: 정보처리기능사, 정보기기운용기능사, 컴퓨터그래픽스기능사, 워드프로세서 1급, 컴퓨터활용능력 2급, ITQ 3종)

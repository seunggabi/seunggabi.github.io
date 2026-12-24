---
title: "Airflow 3에서 태스크 하나가 실행되기까지"
date: 2026-11-21 05:16:00 +0900
categories: [Orchestration, Airflow]
tags: [airflow, scheduler, concept]
description: "Airflow 3에서 태스크가 scheduled에 오래 머무는 원인을 스케줄러, DAG processor, executor, triggerer, pool의 역할로 따라가며 태스크 하나가 실행되기까지를 정리한다."
mermaid: true
---

Airflow에서 태스크가 몇 시간째 `scheduled`에 머물러 있다면 원인은 태스크 코드가 아니다. 풀 슬롯이나 동시성 한도가 막고 있거나, 센서가 워커 슬롯을 다 잡고 있을 가능성이 크다.

새 DAG가 UI에 늦게 뜨거나 스케줄러가 느려지는 것도 대개 실행이 아니라 파싱 쪽 문제다. 어느 컴포넌트가 무엇을 맡는지 알면 상태 이름만 보고 원인을 좁힐 수 있다. 이 글은 태스크 하나가 파싱되고, 골라지고, 실행되기까지를 순서대로 따라간다.

날짜, 템플릿, catchup과 백필은 [멱등한 Airflow DAG 글](/posts/airflow-idempotent-dags/)에 정리했다.

버전은 Airflow 3.4.0 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| 스케줄러 | DAG run을 만들고, 실행할 수 있는 태스크를 골라 executor에 넘긴다 |
| DAG processor | DAG 파일을 파싱해 직렬화한 DAG를 metadata DB에 넣는 별도 프로세스 |
| API server | UI, REST API, 워커용 Task Execution API를 제공한다 |
| Task Execution API | 워커가 상태, 하트비트, XCom을 DB 대신 API server로 주고받는 통로 |
| executor | 태스크를 어디서 돌릴지 정한다. 스케줄러 프로세스 안에서 돈다 |
| triggerer | deferred 태스크의 trigger를 asyncio 루프에서 돌린다 |
| pool | 여러 DAG가 나눠 쓰는 슬롯 묶음. 기본 `default_pool`은 128슬롯 |
| deferrable | 기다리는 동안 태스크를 워커에서 내리고 triggerer에 대기를 맡긴다 |
| XCom | 태스크 사이에 넘기는 작은 값. 기본은 metadata DB에 저장된다 |
| asset | 태스크가 갱신하는 데이터의 이름. Airflow 2의 dataset이 바뀐 이름이다 |

## 어떤 프로세스가 떠 있어야 하나

먼저 그림 전체를 본다. 화살표는 누가 누구와 주고받는지를 뜻한다.

```mermaid
flowchart LR
  B["DAG bundle"] --> DP["DAG processor"]
  DP -->|"직렬화한 DAG"| DB[("metadata DB")]
  S["스케줄러 + executor"] <--> DB
  S -->|"큐, Pod"| W["워커"]
  W -->|"Task Execution API"| API["API server"]
  API <--> DB
  T["triggerer"] <--> DB
```

Airflow 3에서 반드시 떠야 하는 것은 다섯 가지다.

- 스케줄러는 언제 무엇을 돌릴지 정한다.
- DAG processor는 DAG 파일을 읽어 DB에 넣는다.
- API server는 UI와 REST API, 워커의 보고 창구를 맡는다.
- metadata DB는 DAG, run, 태스크 상태를 모두 저장한다.
- DAG bundle은 DAG 파일을 가져오는 출처다. 로컬 폴더나 Git 저장소 같은 것이다.

워커는 LocalExecutor라면 스케줄러 안에 들어간다. triggerer는 deferrable 태스크(기다리는 동안 워커를 비워 두는 태스크)를 쓸 때만 필요하다.

2.x에서는 스케줄러가 파싱도 했다. 3에서는 로컬 개발 환경이라도 `airflow dag-processor`를 따로 띄운다. 웹서버는 `airflow api-server`로 바뀌었다.

가장 큰 변화는 워커다. 2.x 워커는 태스크 상태를 metadata DB에 직접 썼다. 3에서는 상태 전환, 하트비트(살아 있다는 주기적 신호), XCom을 Task Execution API(워커 전용 HTTP 창구)로 API server에 보내고, API server가 DB에 쓴다. 태스크 코드를 돌리는 하위 프로세스는 metadata DB에 직접 붙지 않는다. 워커는 짧게 쓰는 자격 증명으로 Execution API에 보고한다.

그래서 태스크 안에서 Airflow DB 세션이나 모델을 import하던 코드는 3에서 깨진다. Task SDK나 Airflow Python Client로 바꿔야 한다. 예외도 있다. DAG processor와 triggerer는 여전히 DB에 붙은 채 DAG 작성자의 코드를 돌린다.

## DAG 파일은 실행과 상관없이 계속 파싱된다

DAG processor는 두 주기로 돈다. 하나는 bundle에 어떤 파일이 있는지 목록을 새로 읽는 주기로, `refresh_interval`(기본 300초)이다. 다른 하나는 이미 아는 파일을 다시 파싱하는 주기로, 바뀌지 않은 파일도 `min_file_process_interval`(기본 30초)이 지나면 다시 읽는다. 새 DAG 파일이 몇 분 늦게 보이는 건 앞의 목록 갱신 주기 때문이다.

파싱은 파일을 import하는 일이다. 그래서 오퍼레이터 밖 최상위 코드는 태스크가 돌든 말든 매번 실행된다. 최상위에서 `Variable.get()`을 부르면 파싱마다 DB나 secrets 조회가 일어난다. `requests.get()`을 부르면 파싱마다 네트워크 호출이 일어난다. 30초마다 파싱한다면 태스크가 하루 한 번 돌아도 호출은 하루 2,880번이다.

Variable은 {% raw %}`{{ var.value.threshold }}`{% endraw %}처럼 템플릿 필드에 넣으면 실행 직전에만 읽힌다.

파싱에는 시간 제한도 있다. 파일 하나는 `dag_file_processor_timeout`(기본 50초) 안에, 그중 모듈 import는 `dagbag_import_timeout`(기본 30초) 안에 끝나야 한다. 최상위에서 느린 API를 부르면 그 파일의 DAG 전체가 import 에러가 된다.

pandas 같은 무거운 import는 태스크 함수 안으로 옮긴다. `time python dag_file.py`로 재 보면 파싱 비용이 바로 보인다.

## 스케줄러 루프와 태스크 상태

스케줄러는 루프를 돌며 매번 세 가지를 한다.

1. 새 DAG run이 필요한 DAG에 run을 만든다.
2. run들을 살펴 실행할 수 있게 된 태스크 인스턴스를 고른다.
3. 풀과 동시성 한도 안에서 그 태스크를 executor에 넘긴다.

세 번째 단계에는 문제가 하나 있다. 스케줄러가 두 대라고 하자. 풀에 빈 슬롯이 1개 남았을 때 두 대가 동시에 "1개 남았다"를 읽으면, 각자 태스크를 하나씩 넘겨 슬롯 2개를 쓰게 된다.

그래서 이 단계는 critical section(한 번에 한 스케줄러만 들어가는 구간)으로 돈다. 들어갈 때 풀 테이블 행 전체에 쓰기 잠금을 건다. 다른 스케줄러는 잠금이 풀릴 때까지 기다렸다가, 줄어든 슬롯 수를 보고 판단한다. 그래서 슬롯이 이중으로 나가지 않는다.

스케줄러끼리는 직접 통신하지 않고 이렇게 DB 행 잠금으로 맞춘다. 스케줄러 여러 대는 PostgreSQL 12 이상과 MySQL 8.0 이상에서 지원한다.

태스크 인스턴스가 거치는 상태는 이렇다.

| 상태 | 뜻 | 오래 머물면 볼 곳 |
|---|---|---|
| `scheduled` | 의존성이 풀려 실행 대상이 됐다 | 풀 슬롯, `max_active_tasks`, `parallelism` |
| `queued` | executor에 넘어갔고 워커를 기다린다 | 워커 수, Celery 큐, Pod 생성 |
| `running` | 워커에서 도는 중 | 태스크 로그, 하트비트 |
| `up_for_retry` | 실패했고 retry가 남았다 | `retry_delay` |
| `up_for_reschedule` | reschedule 모드 센서가 다음 확인을 기다린다 | `poke_interval` |
| `deferred` | trigger에 넘겨 triggerer가 기다린다 | triggerer 프로세스 |

`running`인데 워커가 OOM(메모리 부족)으로 죽은 태스크는 하트비트가 끊기는 것으로 잡힌다. 예전에 zombie라고 부르던 경우다. Airflow가 주기적으로 찾아 retry가 남았으면 다시 돌리고, 아니면 `failed`로 둔다.

## 태스크는 어디서 도나

이 질문에 답하는 것이 executor다. 스케줄러가 "이 태스크를 돌려라"라고 넘기면, executor가 어디서 어떻게 돌릴지 정한다.

| executor | 태스크가 도는 곳 | 맞는 경우 |
|---|---|---|
| `LocalExecutor` | 스케줄러가 띄운 하위 프로세스 | 기본값. 단일 머신, SQLite 로컬 개발 |
| `CeleryExecutor` | 브로커 큐를 구독하는 상시 워커 | 짧은 태스크가 많고 시작 지연이 싫을 때 |
| `KubernetesExecutor` | 태스크마다 새 Pod | 태스크별 이미지, 자원, 격리가 필요할 때 |

Celery는 워커가 떠 있어 빨리 시작하는 대신 놀 때도 자원을 쓴다. Kubernetes는 Pod를 띄우는 만큼 늦게 시작하는 대신 태스크마다 자원을 따로 잡는다.

[Airflow Helm release 이름 글](/posts/airflow-helm-release-name/)에서 뜨지 않은 Redis와 PostgreSQL이 이 구조의 부품이다. 그 글의 커뮤니티 차트(`airflow-helm/charts`)는 기본 executor가 CeleryExecutor다. 그래서 Celery 브로커(태스크 메시지를 워커에게 전달하는 큐)인 Redis와 metadata DB인 PostgreSQL을 서브차트로 같이 띄운다.

executor는 섞어 쓸 수도 있다. 짧은 태스크는 Celery로, 무거운 태스크 몇 개만 Pod로 보내는 식이다. `[core] executor = CeleryExecutor,KubernetesExecutor`처럼 쓰면 첫 번째가 기본값이다. 특정 태스크만 Pod로 보내려면 오퍼레이터에 `executor="KubernetesExecutor"`를, DAG 전체라면 `default_args`에 넣는다. 목록에 없는 executor를 지정한 DAG는 파싱에 실패한다.

이 방식은 2.10부터 쓸 수 있다. 예전에 같은 일을 하던 `CeleryKubernetesExecutor`와 `LocalKubernetesExecutor`는 3.0에서 빠졌다.

## scheduled에서 왜 안 넘어가나

태스크가 executor로 넘어가려면 한도 여러 개를 동시에 통과해야 한다. 하나라도 꽉 차면 `scheduled`에 머문다.

| 한도 | 범위 | 기본값 |
|---|---|---|
| `[core] parallelism` | 스케줄러 하나가 동시에 돌리는 태스크 인스턴스 | 32 |
| pool 슬롯 | 같은 풀을 쓰는 모든 DAG의 태스크 | `default_pool` 128 |
| DAG `max_active_tasks` | run 하나 안에서 동시에 도는 태스크 (2.x에서는 DAG 전체) | 16 |
| 태스크 `max_active_tis_per_dag` | 같은 태스크의 동시 실행 인스턴스 | 없음 |

풀은 DAG를 가로질러 공유 자원을 지킨다. 같은 DB를 때리는 태스크를 한 풀에 넣으면, DAG가 달라도 그 DB로 가는 동시 쿼리가 풀 크기로 묶인다.

무거운 태스크는 `pool_slots`를 2 이상 줘서 슬롯을 더 차지하게 한다. 슬롯이 비면 `priority_weight`가 높은 태스크부터 나간다.

`parallelism`은 스케줄러당 값이다. 스케줄러가 둘이면 전체 상한도 대략 두 배다.

DAG의 `max_active_runs`(기본 16)는 이 표보다 앞에서 걸린다. 스케줄러는 `running` 상태인 run의 태스크만 executor 후보로 고른다. 한도가 차면 새 스케줄 run은 아예 만들어지지 않고, 수동으로 트리거한 run은 `queued`에서 기다린다. 어느 쪽이든 태스크는 `scheduled`까지 가지 않는다.

3에서 `max_active_tasks`는 run 단위로 바뀌었다. 그래서 한 DAG 전체의 동시 실행은 두 값을 곱해서 봐야 한다. `max_active_runs=3`, `max_active_tasks=4`라면 run 3개가 각자 4개씩, 그 DAG에서만 최대 12개가 동시에 돌 수 있다.

아래 예시는 이 한도들과 다음 절의 deferrable 센서를 한 DAG에 모은 것이다. 4슬롯짜리 `warehouse` 풀을 먼저 만들고, 파일이 생길 때까지 기다린 뒤 `load`를 그 풀에서 슬롯 2개로 돌린다. `load`가 성공하면 `raw_orders` 에셋이 갱신됐다는 기록이 남는다.

{% raw %}
```python
# Airflow 3.4.0 + apache-airflow-providers-standard
# 먼저 풀을 만든다: airflow pools set warehouse 4 "warehouse queries"
from datetime import datetime
from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import DAG, Asset, task

raw_orders = Asset("s3://example-bucket/raw/orders/")

with DAG(dag_id="orders_daily", schedule="0 1 * * *", start_date=datetime(2026, 11, 1),
         max_active_runs=1, max_active_tasks=4):
    wait = FileSensor(task_id="wait_for_export", filepath="/data/export/{{ ds }}/_SUCCESS",
                      poke_interval=60, deferrable=True)

    @task(pool="warehouse", pool_slots=2, outlets=[raw_orders])
    def load():
        print("load orders")

    wait >> load()
```
{% endraw %}

## 기다리는 태스크는 슬롯을 얼마나 잡나

| 방식 | 기다리는 동안 | 맞는 경우 |
|---|---|---|
| 센서 `poke` (기본) | 워커 슬롯을 계속 잡는다 | 초 단위로 자주 확인할 때 |
| 센서 `reschedule` | 확인할 때만 슬롯을 잡고 `up_for_reschedule`로 쉰다 | 분 단위 이상으로 확인할 때 |
| deferrable | 워커에서 내려가 `deferred`, triggerer가 기다린다 | 오래 기다리거나 외부 이벤트를 기다릴 때 |

센서 기본 `poke_interval`은 60초다. 몇 시간짜리 대기를 poke 센서 여러 개로 걸면 문제가 생긴다. 아무 일도 안 하는 센서가 워커 슬롯을 차지하고, 진짜 작업은 `queued`에 쌓인다. 워커 슬롯이 8개인데 poke 센서 8개가 파일을 기다리면, 그동안 다른 태스크는 하나도 못 돈다.

deferrable 태스크는 기다리는 일을 워커 대신 triggerer에 맡긴다. triggerer는 asyncio(파이썬의 비동기 이벤트 루프)로 trigger 여러 개를 한 프로세스에서 같이 기다리는 프로세스다. trigger는 "이 파일이 생기면 알려 달라" 같은 대기 조건을 담은 작은 객체다. 흐름은 이렇다.

1. 태스크가 워커에서 돌다가 `self.defer(trigger=..., method_name=...)`를 부른다.
2. 태스크는 `deferred` 상태가 되고 워커 슬롯을 비운다.
3. triggerer가 trigger를 돌리며 기다린다.
4. 이벤트가 오면 스케줄러가 태스크를 다시 잡는다.
5. 워커에서 `method_name`으로 지정한 메서드부터 이어 실행한다.

5번은 새로 시작하는 실행이다. 그래서 `self`에 넣어 둔 값은 사라지고, `defer`에 `kwargs`로 넘긴 것만 남는다.

triggerer 하나는 기본 1000개의 trigger를 맡는다. deferred 태스크는 기본 설정에서 풀 슬롯을 차지하지 않는다. 주의할 점은 한 프로세스가 trigger를 모두 돌린다는 것이다. trigger의 `run`에서 blocking 호출을 하면 그 triggerer의 이벤트 루프 전체가 멈춘다.

`[operators] default_deferrable`을 켜면 지원하는 오퍼레이터와 센서가 모두 deferrable로 돈다.

[TableauOperator 글](/posts/airflow-tableau-template-fields/)의 예시는 `blocking_refresh=True`였다. 이 모드에서 오퍼레이터는 `execute` 안에서 새로고침 작업 상태를 `check_interval`(기본 20초)마다 확인한다. 그래서 끝날 때까지 워커 슬롯 하나를 쓴다. 코드가 단순하고 실패가 그 태스크에 바로 드러나는 구성이다.

새로고침이 길고 여러 개가 겹친다면 실행과 대기를 나눌 수 있다. `blocking_refresh=False`로 job id만 받고, 그 id를 `TableauJobStatusSensor`에 reschedule 모드로 넘긴다.

## XCom은 작은 값, 에셋은 갱신 신호

XCom은 작은 값을 넘기는 용도다. `@task`의 반환값은 `return_value` 키로 저장된다. 기본 백엔드는 값을 직렬화해 metadata DB의 JSON 컬럼(PostgreSQL은 JSONB)에 넣는다. 그래서 데이터프레임을 그대로 넘기면 DB 행과 API 요청이 함께 커진다.

큰 값은 DB 대신 객체 저장소로 보낸다. `apache-airflow-providers-common-io`의 `XComObjectStorageBackend`를 쓰면 된다. `[common.io] xcom_objectstorage_threshold`보다 큰 값은 S3 같은 저장소에 쓰고 DB에는 참조만 남긴다.

3에서는 `xcom_pull()`에 `task_ids`를 안 주면 현재 태스크에서만 찾는다.

에셋은 데이터를 옮기지 않고 "이 데이터가 갱신됐다"는 신호만 남긴다. 위 예시의 `load`처럼 `outlets`에 에셋을 둔 태스크가 성공하면 asset event가 생긴다. 실패하거나 skip되면 안 생긴다.

그 데이터를 쓰는 DAG는 `schedule=[raw_orders]`로 건다. 그러면 `orders_daily`의 `load`가 성공할 때마다 그 DAG가 돈다. 에셋을 여러 개 주면 지난 run 이후 모두 한 번 이상 갱신돼야 돈다. `&`와 `|`로 조건을 짜거나, `AssetOrTimeSchedule`로 시간 스케줄과 섞을 수도 있다.

Airflow 밖의 시스템이 쓴 데이터는 Airflow가 모른다. REST API로 asset event를 보내거나, `AssetWatcher`로 외부 큐를 지켜봐야 반영된다. 2.x의 `airflow.datasets.Dataset`은 `airflow.sdk.Asset`이 됐다.

## 참고 자료

- Airflow 3.4.0 문서: [Architecture Overview](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html), [Upgrading to Airflow 3](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html), [Dag File Processing](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dagfile-processing.html), [Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Scheduler](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/scheduler.html), [Tasks](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html), [Executor](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/index.html), [Pools](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html), [Configuration Reference](https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html)
- [Sensors](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/sensors.html), [Deferrable Operators & Triggers](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html)
- [XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html), [Object Storage XCom Backend](https://airflow.apache.org/docs/apache-airflow-providers-common-io/stable/xcom_backend.html), [Asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html)
- 소스: [dag.py](https://github.com/apache/airflow/blob/3.4.0/task-sdk/src/airflow/sdk/definitions/dag.py), [sensor.py](https://github.com/apache/airflow/blob/3.4.0/task-sdk/src/airflow/sdk/bases/sensor.py), [xcom.py](https://github.com/apache/airflow/blob/3.4.0/airflow-core/src/airflow/models/xcom.py) (3.4.0), [TableauOperator](https://github.com/apache/airflow/blob/main/providers/tableau/src/airflow/providers/tableau/operators/tableau.py)

## English summary

Airflow 3 splits the work into a scheduler, a separate DAG processor, an API server, an optional triggerer, and workers that report through the Task Execution API instead of touching the metadata database. Top-level code in a DAG file runs on every parse, so heavy imports and network calls belong inside tasks or templates. `max_active_runs` limits how many DAG runs are active, and a scheduled task must then pass scheduler parallelism, pool slots, and `max_active_tasks`, which became a per-run limit in Airflow 3. A poke sensor holds a worker slot while it waits, reschedule mode frees it between checks, and a deferrable task hands the wait to the triggerer. In the DAG from my TableauOperator PR post, the operator waits for the refresh itself, which keeps the DAG simple at the cost of one worker slot for the whole refresh.

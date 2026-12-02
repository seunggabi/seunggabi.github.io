---
title: "Facade 패턴: Athena 쿼리 한 줄 뒤에 숨긴 세 가지 API"
date: 2026-12-02 23:00:00 +0900
categories: [Batch & Query, Athena]
tags: [design-pattern, facade, python, boto3, athena, spark, airflow, concept]
description: "DAG마다 복사되던 Athena 실행 코드를 query(sql) 하나로 묶는 예로 Facade 패턴이 무엇을 숨기고 무엇은 열어 둬야 하는지, SparkSession, SLF4J, Airflow Hook에서는 어떤 모양인지 다룬다."
mermaid: true
---

Athena 쿼리 하나를 돌려 결과를 받으려면 boto3로 API를 세 번 부른다. 쿼리를 시작하고, 끝날 때까지 상태를 묻고, 결과를 페이지 단위로 받는다. 이 코드를 DAG(Airflow에서 작업 순서를 정의한 단위)마다 복사해 두면 이런 모양이 여러 군데 생긴다. 아래 코드는 모두 설명을 위해 만든 예시다.

```python
athena = boto3.client("athena")
qid = athena.start_query_execution(QueryString=sql, WorkGroup="primary")["QueryExecutionId"]
while True:
    state = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
    if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
        break
    time.sleep(1)
# FAILED 처리, 결과 페이지 넘기기, 컬럼 이름 붙이기 ...
```

복사본마다 조금씩 다르다. 어떤 곳은 `CANCELLED`를 빼먹고, 어떤 곳은 결과 1,000행까지만 읽는다. 이 세 API를 `query(sql)` 하나 뒤로 숨기는 것이 Facade 패턴이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| 하위 시스템 | 여러 클래스나 API가 모여 하나의 일을 하는 덩어리. 여기서는 Athena API |
| Facade | 하위 시스템 앞에 두는 단순한 입구. 자주 하는 일을 한 번의 호출로 줄인다 |
| 탈출구 | Facade가 감싼 원래 객체에 직접 닿는 길. 드문 기능을 쓸 때 필요하다 |
| Adapter | 이미 있는 인터페이스를 다른 인터페이스로 바꿔 끼우는 패턴 |

## Facade는 무엇을 하나

GoF(Gang of Four)의 디자인 패턴 책은 Facade를 하위 시스템의 여러 인터페이스를 더 쓰기 쉬운 하나의 입구로 묶는 인터페이스라고 정의한다. 새 기능을 더하지 않는다. 이미 있는 호출들을 자주 쓰는 순서대로 엮어 줄 뿐이다.

```mermaid
flowchart LR
  subgraph Before["Facade 없이"]
    A1["DAG A"] --> S1["start_query_execution"]
    A1 --> G1["get_query_execution"]
    A1 --> R1["get_query_results"]
    B1["DAG B"] -.->|"같은 세 호출 복사"| S1
  end
  subgraph After["Facade 뒤로"]
    A2["DAG A"] --> F["Athena.query(sql)"]
    B2["DAG B"] --> F
    F --> API["Athena API 세 개"]
  end
```

DAG는 이제 `query(sql)`만 부른다. 상태를 몇 초마다 묻는지, 실패를 어떻게 알리는지, 페이지를 어떻게 넘기는지는 Facade 한 곳에 있다.

## Athena 앞에 두면 어떤 모양인가

```python
class Athena:
    def __init__(self, client, workgroup="primary", poll_seconds=1.0, sleep=time.sleep):
        self.client = client  # boto3.client("athena"), 일부러 공개
        self.workgroup = workgroup
        self.poll_seconds = poll_seconds
        self.sleep = sleep

    def query(self, sql):
        qid = self.client.start_query_execution(
            QueryString=sql, WorkGroup=self.workgroup)["QueryExecutionId"]
        self._wait(qid)
        return list(self._rows(qid))

    def _wait(self, qid):
        while True:
            status = self.client.get_query_execution(
                QueryExecutionId=qid)["QueryExecution"]["Status"]
            if status["State"] == "SUCCEEDED":
                return
            if status["State"] in ("FAILED", "CANCELLED"):
                raise AthenaQueryError(f"{qid} {status['State']}: {status.get('StateChangeReason', '')}")
            self.sleep(self.poll_seconds)

    def _rows(self, qid):
        kwargs = {"QueryExecutionId": qid, "MaxResults": 1000}
        names, first = None, True
        while True:
            page = self.client.get_query_results(**kwargs)
            if names is None:
                names = [c["Name"] for c in page["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
            for row in page["ResultSet"]["Rows"]:
                values = [c.get("VarCharValue") for c in row["Data"]]
                if first and values == names:  # 첫 행이 컬럼 이름 반복이면 건너뜀
                    first = False
                    continue
                first = False
                yield dict(zip(names, values))
            if "NextToken" not in page:
                return
            kwargs["NextToken"] = page["NextToken"]
```

boto3에는 Athena 쿼리가 끝나길 기다려 주는 waiter(조건이 될 때까지 대신 기다려 주는 도구)가 없다. 그래서 `_wait`의 반복문을 직접 둔다. 상태는 `QUEUED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `CANCELLED` 다섯 가지이고, 일시적인 오류가 나면 `RUNNING`에서 `QUEUED`로 돌아가기도 한다. 끝난 상태 셋 중 하나가 나올 때까지 계속 묻는다.

`get_query_results`는 한 번에 최대 1,000행을 주고, 나머지는 `NextToken`으로 이어 받는다. 컬럼 이름은 응답의 메타데이터(`ColumnInfo`)에서 읽는다. SELECT 결과는 보통 첫 페이지 첫 행에 컬럼 이름이 한 번 더 온다. 그래서 첫 행이 컬럼 이름과 같을 때만 건너뛴다. 값이 우연히 컬럼 이름과 똑같은 첫 행까지 건너뛰는 한계는 있다.

클라이언트와 `sleep`을 밖에서 넣게 해서, 가짜 클라이언트로 AWS 없이 상태 변화와 페이지 넘김을 테스트할 수 있다.

## 무엇은 숨기지 않나

Facade가 하위 시스템을 완전히 가리면, 드문 기능 하나 때문에 Facade를 고치거나 우회 코드를 다시 쓰게 된다. 그래서 `self.client`를 공개로 남겼다. 이렇게 원래 객체로 바로 가는 길이 탈출구다. 테이블 메타데이터 조회(`get_table_metadata`)나 워크그룹 목록(`list_work_groups`)처럼 가끔 쓰는 기능은 원래 클라이언트로 부른다.

| 넣는다 | 넣지 않는다 |
|---|---|
| 모든 DAG가 똑같이 하는 일(시작, 대기, 페이지 넘김, 실패 처리) | 몇 곳만 쓰는 옵션 |
| 실수하기 쉬운 규칙(끝난 상태 셋, 1,000행 제한) | 업무 판단(재시도 횟수, 알림 대상) |

## 데이터 도구에서는 어떤 모양인가

이미 쓰는 도구에도 같은 모양이 많다.

| 도구 | 무엇을 묶나 |
|---|---|
| Spark `SparkSession` | Spark 2.0부터 모든 기능의 입구. 예전의 `SQLContext`, `HiveContext`를 대신하고, 옛 입구는 하위 호환으로 남았다 |
| SLF4J | 이름부터 Simple Logging Facade for Java다. 코드는 SLF4J API만 쓰고, 실제 로깅 프레임워크는 배포할 때 끼운다 |
| Airflow `AthenaHook` | Hook은 Airflow가 외부 시스템 연결을 감싼 클래스다. `run_query`로 시작하고 `poll_query_status`로 끝난 상태까지 기다린다(최대 시도 횟수를 줄 수 있다). 위 예시의 시작과 대기 부분을 맡는 Hook이다 |
| boto3 resource | API를 그대로 부르는 저수준 client 위에 얹은 객체지향 인터페이스. 다만 AWS는 resource에 새 기능을 더하지 않겠다고 밝혔다 |

마지막 줄은 Facade의 대가를 보여 준다. 감싼 쪽이 원래 API를 따라가지 못하면, 새 기능은 결국 아래층에서 써야 한다.

## Adapter와는 무엇이 다른가

둘 다 다른 객체를 감싸지만 목적이 다르다. Adapter는 인터페이스가 맞지 않는 객체를 정해진 인터페이스에 맞춘다. Facade는 인터페이스가 너무 많고 복잡할 때 자주 쓰는 길만 남긴다. SLF4J는 둘 다 쓴다. 코드가 보는 쪽은 Facade이고, 그 뒤에서 log4j 같은 프레임워크를 SLF4J API에 맞추는 provider(옛 이름은 바인딩)는 Adapter 역할로 볼 수 있다.

## 스스로 묻고 답하기

### Facade가 커지면 어떻게 하나

`query` 옆에 `upload_to_s3`, `notify_slack`처럼 다른 하위 시스템의 일까지 붙으면 모든 일을 아는 거대 객체가 된다. Facade는 하위 시스템마다 하나씩 두고, 여럿을 엮는 일은 DAG에 맡긴다.

### 이미 Airflow `AthenaHook`이 있는데 따로 만들 이유가 있나

Airflow 안에서만 쓴다면 Hook으로 충분하다. 같은 쿼리를 Airflow 밖의 배치나 노트북에서도 돌린다면, Airflow 의존성 없는 얇은 Facade가 더 가볍다.

## 참고 자료

- [Refactoring.Guru: Facade](https://refactoring.guru/design-patterns/facade), [Wikipedia: Facade pattern](https://en.wikipedia.org/wiki/Facade_pattern)
- [Athena API: QueryExecutionStatus](https://docs.aws.amazon.com/athena/latest/APIReference/API_QueryExecutionStatus.html), [GetQueryResults](https://docs.aws.amazon.com/athena/latest/APIReference/API_GetQueryResults.html), [boto3: get_query_execution](https://docs.aws.amazon.com/boto3/latest/reference/services/athena/client/get_query_execution.html)
- [boto3: Resources](https://docs.aws.amazon.com/boto3/latest/guide/resources.html)
- [Spark SQL Getting Started](https://spark.apache.org/docs/latest/sql-getting-started.html), [Spark SQL 마이그레이션 가이드](https://spark.apache.org/docs/latest/sql-migration-guide.html)
- [SLF4J](https://www.slf4j.org/), [SLF4J 매뉴얼](https://www.slf4j.org/manual.html)
- [Airflow Amazon provider: AthenaHook](https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/_api/airflow/providers/amazon/aws/hooks/athena/index.html)

## English summary

A Facade is a simple front door to a complex subsystem. To run one Athena query with boto3, you start the query, poll its state, and page through the results, and this code tends to get copied into every DAG. The example wraps the three calls in one `query(sql)` method that waits for the three final states and reads past the 1,000-row page limit. It keeps the original client public, because a Facade that hides everything pushes people back to workaround code. SparkSession, SLF4J and Airflow's AthenaHook follow the same idea. A Facade should cover what every caller does the same way and leave rare options to the layer below.

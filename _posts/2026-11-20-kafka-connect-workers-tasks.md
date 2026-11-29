---
title: "Kafka Connect의 워커와 태스크가 나눠 맡는 일"
date: 2026-11-20 06:02:00 +0900
categories: [Ingestion & CDC, Kafka Connect]
tags: [kafka-connect, kafka, msk-connect, debezium, iceberg, schema-registry, exactly-once, concept]
description: "Kafka Connect에서 워커, 커넥터, 태스크가 맡는 일을 나누고, 커넥터는 RUNNING인데 태스크가 죽은 CDC 파이프라인을 진단하는 법을 정리한다."
mermaid: true
---

커넥터 상태는 RUNNING인데 sink 컨슈머 그룹에 멤버가 하나도 없다. Kafka Connect는 커넥터와 태스크의 상태를 따로 기록한다. 그리고 예외로 죽은 태스크를 스스로 다시 띄우지 않는다. 그래서 CDC(원천 DB의 변경을 이벤트로 뽑아 보내는 방식) 파이프라인을 진단할 때는 커넥터 상태보다 sink 컨슈머 그룹부터 보는 편이 낫다.

버전은 Apache Kafka 4.4 기준이다.

## 워커, 커넥터, 태스크

Kafka Connect는 외부 시스템과 Kafka 사이에서 데이터를 옮기는 프레임워크다. source는 외부에서 읽어 Kafka에 쓰고, sink는 Kafka에서 읽어 외부에 쓴다. 이 일을 세 단위가 나눠 맡는다.

| 단위 | 하는 일 |
|---|---|
| 워커 | JVM 프로세스. 커넥터와 태스크를 스레드로 띄운다 |
| 커넥터 | 설정을 읽고 일을 최대 `tasks.max`개의 태스크 설정으로 나눈다. 데이터는 직접 옮기지 않는다 |
| 태스크 | 실제로 복사한다. source는 `poll()`로 외부에서 읽어 Kafka에 쓰고, sink는 Kafka에서 읽은 묶음을 `put()`으로 외부에 쓴다 |

병렬성은 커넥터가 일을 얼마나 나눌 수 있느냐에 달려 있다. Debezium MySQL 커넥터는 binlog(MySQL이 변경을 순서대로 적는 로그)를 태스크 하나로만 읽는다. `tasks.max`를 1보다 크게 두면 `Only a single connector task may be started`로 태스크 구성이 실패한다.

sink 태스크는 `connect-<커넥터 이름>` 컨슈머 그룹의 멤버다. 그룹 안에서 파티션 하나는 멤버 하나만 읽으므로, 파티션 수보다 많은 태스크는 놀게 된다. 파티션이 6개인데 태스크를 8개 두면 2개는 할 일이 없다.

## 분산 모드는 상태를 내부 토픽 세 개에 둔다

분산 모드에서는 같은 `group.id`를 쓰는 워커들이 한 Connect 클러스터가 된다. 워커는 상태를 로컬에 두지 않고 Kafka 토픽에 쓴다. 이 토픽에는 compaction(키마다 최신 값만 남기고 옛 값을 지우는 정리)을 건다. 필요한 것은 커넥터마다 최신 설정과 최신 위치뿐이라서다.

| 워커 설정 | 담는 것 | 기본 파티션 | 기본 복제 계수 |
|---|---|---|---|
| `config.storage.topic` | 커넥터와 태스크 설정 | 1 (반드시 1) | 3 |
| `offset.storage.topic` | source 오프셋 | 25 | 3 |
| `status.storage.topic` | 커넥터와 태스크 상태 | 5 | 3 |

MSK Connect(AWS가 운영해 주는 Kafka Connect)는 커넥터를 만들 때마다 내부 토픽을 새로 만든다. 이름은 `__amazon_msk_connect_<offsets|status|configs>_<커넥터 이름>_<커넥터 ID>` 형식이다. config와 status 토픽은 커넥터끼리 공유할 수 없고, offset 토픽만 워커 설정의 `offset.storage.topic`으로 고정할 수 있다.

고정 offset 토픽을 워커 설정에 넣어 두면 쓸모가 있다. Debezium 커넥터를 지우고 다시 만들어도, 새 커넥터가 그 토픽에서 이전 binlog 위치를 찾아 이어 읽는다.

## 리밸런스는 옮길 태스크만 멈춘다

워커가 들어오거나 나가면 리밸런스(그룹 멤버가 바뀔 때 맡을 일을 멤버들에게 다시 나눠 주는 과정)가 일어난다. Connect에서 나눠 주는 일은 커넥터와 태스크다.

예전 방식에서는 리밸런스 때 모든 워커가 맡던 커넥터와 태스크를 전부 내려놓고 다시 받았다. 워커 하나만 바뀌어도 클러스터 전체가 잠깐 멈췄다. 지금 방식은 옮겨야 하는 것만 회수한다. 리더 워커(배정을 계산하는 워커 하나)가 옮길 커넥터와 태스크만 거두고, 나머지는 멈추지 않고 계속 돈다.

이 방식을 incremental cooperative rebalancing이라고 부른다(KIP-415). 2.3.0부터 기본 프로토콜이다. 4.4의 `connect.protocol` 기본값은 `sessioned`인데, 이것도 같은 방식 위에 있다.

워커 하나가 빠져도 Connect는 바로 재배치하지 않는다. `scheduled.rebalance.max.delay.ms`(기본 5분)만큼 기다리고, 그 안에 워커가 돌아오면 원래 태스크를 그대로 돌려받는다. 예를 들어 워커 A, B, C가 태스크 6개를 2개씩 맡다가 C가 재시작했다고 하자. A와 B의 태스크 4개는 계속 돌고, C의 태스크 2개만 C가 돌아올 때까지 쉰다.

롤링 재시작에는 유리하다. 반대로 정말 죽은 워커의 태스크는 그 5분 동안 아무 워커에도 배정되지 않는다. 리밸런스 중에 태스크 재시작을 요청하면 409(Conflict)가 돌아온다.

## source 오프셋과 sink 오프셋은 사는 곳이 다르다

source와 sink는 "어디까지 옮겼나"를 서로 다른 모양으로, 서로 다른 곳에 적는다.

| | source | sink |
|---|---|---|
| 오프셋의 모양 | 커넥터가 정한 맵 (Debezium MySQL이면 binlog 위치) | 토픽 파티션의 Kafka 오프셋 |
| 저장 위치 | `offset.storage.topic` | `__consumer_offsets`, 그룹 `connect-<커넥터 이름>` |
| 커밋 주기 | `offset.flush.interval.ms` (기본 60초) | 같은 설정. 커넥터가 `preCommit()`으로 커밋할 오프셋을 정할 수 있다 |

`preCommit()`은 sink 오프셋을 커밋하기 직전에 워커가 부르는 커넥터 메서드다. 커넥터는 여기서 외부에 실제로 다 쓴 위치를 돌려준다. 그래서 아직 외부에 쓰지 않은 레코드의 오프셋이 먼저 커밋되지 않는다.

source 태스크는 프로듀서가 확인한 레코드의 오프셋만 주기적으로 기록한다. 그래서 레코드는 Kafka에 들어갔는데 오프셋을 쓰기 전에 태스크가 죽으면, 재시작 뒤 같은 레코드를 다시 보낸다. 오프셋 커밋 순서가 전달 보장을 정한다는 이야기는 [Kafka 전달 보장 글](/posts/kafka-delivery-guarantees/)에 있다.

sink 쪽 lag(컨슈머가 아직 읽지 못하고 밀린 레코드 수)도 이 커밋된 오프셋 기준이다. Iceberg sink는 커밋 주기(`iceberg.control.commit.interval-ms`, 기본 5분)마다 파일 정보를 control 토픽에 보낸다. control 토픽은 Iceberg sink가 커밋을 조정하려고 쓰는 내부 토픽이다. 이때 같은 트랜잭션으로 오프셋도 커밋한다.

그래서 오프셋은 5분에 한 번씩 한꺼번에 앞으로 간다. sink lag 그래프가 5분 동안 오르다 뚝 떨어지는 톱니 모양을 그리는 이유다.

## 컨버터와 SMT는 태스크 안에서 레코드마다 돈다

레코드 하나가 태스크 안에서 지나는 길은 아래와 같다. 컨버터는 레코드와 바이트 사이를 바꾸고, SMT(Single Message Transform)는 레코드 하나를 조금 고친다. source는 SMT를 먼저 거친 뒤 컨버터로 바이트를 만들고, sink는 그 반대 순서다.

```mermaid
flowchart LR
  subgraph SRC["source 태스크"]
    P["poll()"] --> T1["SMT"] --> C1["컨버터<br/>Connect 레코드를 바이트로"] --> PR["프로듀서"]
  end
  subgraph SNK["sink 태스크"]
    CO["컨슈머"] --> C2["컨버터<br/>바이트를 Connect 레코드로"] --> T2["SMT"] --> PU["put()"]
  end
  PR --> K[("Kafka 토픽")] --> CO
```

컨버터는 Connect 내부 레코드와 Kafka에 저장되는 바이트 사이를 오간다. 예를 들어 Avro 컨버터는 레코드를 Avro 바이트로 바꾸면서 스키마를 Schema Registry(스키마를 버전별로 보관하는 서버)에 등록한다. 워커 설정에 기본값을 두고 커넥터 설정에서 덮어쓸 수 있다. MSK Connect의 기본 워커 설정은 키와 값 모두 `StringConverter`다.

아래는 키와 값을 Avro로 읽고, 실패한 레코드를 DLQ 토픽으로 보내는 sink 설정이다. 앞의 네 줄은 컨버터와 레지스트리 주소이고, 뒤의 네 줄은 오류 처리다.

```properties
# sink 커넥터 설정 예시
key.converter=io.confluent.connect.avro.AvroConverter
key.converter.schema.registry.url=http://schema-registry:8081
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://schema-registry:8081
errors.tolerance=all
errors.log.enable=true
errors.deadletterqueue.topic.name=dlq-orders
errors.deadletterqueue.context.headers.enable=true
```

컨버터 단계에서 태스크가 죽는 예를 들면 이렇다. 원천 컬럼 타입이 바뀌어 새 스키마가 생겼다. 레지스트리는 `BACKWARD` 호환성(새 스키마로 옛 데이터를 읽을 수 있어야 한다는 규칙)에 맞지 않는다며 이 스키마를 거절한다(409). 그러면 source 태스크는 `Tolerance exceeded in error handler`로 죽는다.

레지스트리 등록은 컨버터가 하므로 컨버터 단계의 실패로 보인다(추론이다). 호환성 모드가 무엇을 막는지는 [Avro 스키마 진화 글](/posts/schema-evolution/)에 있다.

SMT는 레코드 하나를 받아 하나를 돌려주는 가벼운 변환이다. 필드 이름을 바꾸거나 보낼 토픽을 바꾸는 정도의 일을 한다. 여러 개를 이어 걸 수 있고, predicate(조건)를 붙여 조건에 맞는 레코드에만 적용할 수 있다.

## errors.tolerance가 덮지 않는 자리

레코드 하나가 실패하면 태스크는 죽을까, 그 레코드만 건너뛸까. 답은 레코드가 어느 단계에서 실패했느냐에 따라 다르다.

`errors.tolerance`는 실패한 레코드를 얼마나 참을지 정한다. 기본값은 `none`이라 첫 오류에서 태스크가 실패한다. `all`로 두면 컨버터와 SMT 단계에서 실패한 레코드를 건너뛴다.

DLQ(dead letter queue, 처리하지 못한 레코드를 따로 모아 두는 토픽)는 `errors.deadletterqueue.topic.name`으로 정하고, sink 커넥터에만 있다. 실패한 원래 레코드를 그 토픽에 쓴다. 위 설정이면 변환에 실패한 레코드는 `dlq-orders`로 가고, 실패 이유가 헤더에 붙는다.

`put()` 안에서 난 예외는 이 설정을 타지 않는다. `put()`은 커넥터가 짠 코드라서, 그 안에서 어느 레코드가 왜 실패했는지 워커는 모른다. 워커는 던져진 예외의 종류만 보고 이렇게 움직인다.

| `put()`이 던진 것 | 워커가 하는 일 |
|---|---|
| `RetriableException` | 모든 파티션을 멈추고 같은 묶음을 다시 `put()` |
| 그 밖의 예외 | `Task is being killed and will not recover until manually restarted` 로그와 함께 태스크 종료 |
| 커넥터가 `ErrantRecordReporter`로 넘긴 레코드 | DLQ에 기록 (2.6부터, 커넥터가 이 기능을 써야 한다) |

`ErrantRecordReporter`는 커넥터가 "이 레코드는 실패했다"고 워커에 직접 알리는 통로다. 커넥터가 예외를 던지는 대신 이걸 부르면, 그 레코드만 DLQ로 가고 태스크는 계속 돈다.

그래서 DLQ를 걸어도, 커넥터 내부 로직에서 나는 오류가 어떻게 처리되는지는 커넥터 구현에 달려 있다. Iceberg sink의 `Cannot convert to boolean`이나 식별자 컬럼 조회 NPE(NullPointerException)가 그런 예다. 둘 다 `put()` 안에서 레코드를 행으로 바꾸거나 식별자 컬럼을 찾다가 나는 예외로 보인다(추론이다). 그 NPE의 원인은 [Iceberg Kafka Connect NPE 글](/posts/iceberg-kafka-connect-mixed-case/)에 있다.

## source 커넥터도 exactly-once로 쓸 수 있다

source의 중복은 앞에서 본 틈에서 생긴다. 레코드는 Kafka에 들어갔는데 오프셋은 아직 적지 않은 순간이다. 3.3부터는 태스크의 프로듀서가 레코드와 그 source 오프셋을 한 트랜잭션(여러 쓰기를 모두 반영하거나 모두 버리는 묶음)에 넣을 수 있다. 그러면 레코드만 남고 오프셋이 빠지는 일이 없어진다.

이 기능이 KIP-618이고, 분산 모드에서만 된다. 워커에는 `exactly.once.source.support=enabled`를 둔다. 기존 클러스터는 먼저 `preparing`으로 한 번 롤링한 뒤 `enabled`로 바꾼다. source 커넥터에는 `exactly.once.support=required`를 둔다.

남은 위험은 좀비 태스크다. 좀비 태스크는 이미 다른 워커로 넘어갔는데 옛 워커에서 아직 살아 쓰고 있는 태스크다. 이걸 막는 장치가 fencing(낡은 쪽의 요청을 거절해 더는 끼어들지 못하게 막는 것)이다.

태스크 프로듀서의 transactional ID(재시작해도 같은 프로듀서로 알아보게 하는 이름)는 `${groupId}-${connector}-${taskId}`이다. 새 세대의 태스크가 뜨기 전에 리더가 이 ID로 이전 세대 프로듀서를 fence한다. 그 뒤로는 좀비 태스크가 쓰려 해도 브로커가 거절한다.

이 보장이 Kafka 안에서 끝난다는 점은 전달 보장 글에 있다. 커넥터가 지원하지 않으면 워커 설정만으로는 얻을 수 없다.

sink 쪽 exactly-once는 커넥터 몫이다. Iceberg sink는 커밋을 한 곳에서 조정해 exactly-once 적재를 내세운다. 다만 스냅샷(원천 테이블 전체를 처음부터 다시 읽어 보내는 일)을 다시 돌려 원천에서 새로 만든 레코드는 이 보장의 범위 밖이다. 같은 행이 새 레코드로 한 번 더 오기 때문이다. 그 중복을 적용 단계에서 다루는 방법은 [CDC 개념 글](/posts/change-data-capture/)에 있다.

## RUNNING 커넥터와 FAILED 태스크

커넥터 인스턴스는 설정을 나눠 주는 일만 한다. 그래서 태스크가 죽어도 커넥터는 RUNNING으로 남는다. 둘은 각자 UNASSIGNED, RUNNING, PAUSED, STOPPED, FAILED, RESTARTING 가운데 하나의 상태를 status 토픽에 쓴다. 둘이 갈리는 대표적인 경우가 태스크 실패다.

Connect는 실패한 태스크를 자동으로 재시작하지 않는다. `POST /connectors/<이름>/restart?includeTasks=true&onlyFailed=true`를 부르면 커넥터의 태스크 가운데 FAILED인 것만 골라 다시 띄운다.

MSK Connect 커넥터 상태(RUNNING, CREATING, UPDATING, DELETING, FAILED)도 태스크 상태를 따라가지 않는다. MSK Connect는 일시적인 오류로 실패한 태스크를 자동으로 복구할 수 있다. 하지만 앞의 409처럼 같은 레코드에서 매번 다시 실패하는 오류는 재시작으로 풀리지 않는다.

그래서 알람은 커넥터 상태보다 데이터가 흐르는지를 보는 편이 낫다. sink 태스크가 죽는 경우는 consumer lag로 잡는다. source가 RUNNING인 채 아무것도 쓰지 않는 경우는 `SourceRecordWriteRate`(초당 Kafka에 쓴 레코드 수)로 잡는 방법이 있다. MSK Connect는 `ErroredTaskCount`도 내보낸다.

## 참고 자료

- [Apache Kafka 4.4 Kafka Connect User Guide (distributed mode, error reporting, exactly-once source)](https://kafka.apache.org/44/kafka-connect/user-guide/)
- [Apache Kafka 4.4 Kafka Connect Administration (rebalancing, connector and task status)](https://kafka.apache.org/44/kafka-connect/administration/)
- [Apache Kafka 4.4 Connector Development Guide (ErrantRecordReporter)](https://kafka.apache.org/44/kafka-connect/connector-development-guide/)
- [Apache Kafka 4.4 Kafka Connect Configs](https://kafka.apache.org/44/configuration/kafka-connect-configs/)
- [WorkerSinkTask.java (apache/kafka)](https://github.com/apache/kafka/blob/trunk/connect/runtime/src/main/java/org/apache/kafka/connect/runtime/WorkerSinkTask.java)
- [KIP-298: Error Handling in Connect](https://cwiki.apache.org/confluence/display/KAFKA/KIP-298%3A+Error+Handling+in+Connect)
- [KIP-415: Incremental Cooperative Rebalancing in Kafka Connect](https://cwiki.apache.org/confluence/display/KAFKA/KIP-415%3A+Incremental+Cooperative+Rebalancing+in+Kafka+Connect)
- [KIP-610: Error Reporting in Sink Connectors](https://cwiki.apache.org/confluence/display/KAFKA/KIP-610%3A+Error+Reporting+in+Sink+Connectors)
- [KIP-618: Exactly-Once Support for Source Connectors](https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors)
- [Confluent: Using Kafka Connect with Schema Registry](https://docs.confluent.io/platform/current/schema-registry/connect.html)
- [Apache Iceberg 1.12 Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/)
- [Understand MSK Connect](https://docs.aws.amazon.com/msk/latest/developerguide/msk-connect.html)
- [Understand MSK Connect workers](https://docs.aws.amazon.com/msk/latest/developerguide/msk-connect-workers.html)
- [Manage source connector offsets using offset.storage.topic (MSK Connect)](https://docs.aws.amazon.com/msk/latest/developerguide/msk-connect-manage-connector-offsets.html)

## English summary

In Kafka Connect a connector only splits work into task configs, and tasks do the copying, so a connector can stay RUNNING while its only task has FAILED and Connect will not restart it. In distributed mode the workers keep configs, source offsets and status in three internal topics, and on MSK Connect pinning the offset topic in the worker config lets a recreated Debezium connector resume from its binlog position. `errors.tolerance` and the sink DLQ cover converters and SMTs, but an exception inside `put()` still kills the task unless the connector reports the record itself. For a CDC pipeline it is safer to check the sink consumer group and alarm on the source write rate than to trust the connector state. Exactly-once in Connect covers redelivered records but not the new copies a re-run snapshot creates, so a pipeline that re-runs snapshots per table may need a periodic dedup job, trading an extra batch for that flexibility.

---
title: "EMR 클러스터를 잡마다 띄우고 내리는 배치"
date: 2026-11-29 07:50:00 +0900
categories: [Batch & Query, Spark]
tags: [aws, spark, airflow, kotlin, iceberg]
description: "EMR이 무엇을 맡는지부터, 왜 상시 클러스터를 두지 않는지, Airflow가 클러스터를 어떻게 띄우는지, 내려가지 않은 클러스터를 어떻게 찾는지까지 차례로 정리했다."
mermaid: true
image:
  path: /assets/img/posts/transient-emr-from-airflow/thumb.webp
  alt: Airflow와 EMR, 저장소를 강조한 플랫폼 지도
---

이 플랫폼에는 상시 EMR 클러스터가 없다. Airflow가 Spark 잡을 돌릴 때마다 클러스터를 새로 띄우고, 잡이 끝나면 내린다. 이렇게 뜨는 클러스터가 하루 수십 개 이하다. 숫자는 실제 값이 아니라 규모를 짐작할 수 있게 바꾼 예시다.

![Airflow와 EMR, 저장소를 강조한 플랫폼 지도](/assets/img/posts/transient-emr-from-airflow/map.webp){: width="1600" height="280" }
_[플랫폼 지도](/posts/data-platform-map/)의 처리 칸에서 EMR과 그 앞뒤를 밝혔다._

## EMR에는 무엇을 보내나

EMR은 AWS가 Spark 같은 분산 처리 엔진을 EC2 위에 클러스터로 띄워 주는 서비스다. 여러 대에 일을 나눠야 할 만큼 데이터가 클 때 쓴다. 이 플랫폼에서는 무거운 변환과 Iceberg 테이블 정리만 EMR에 보내고, 통계 SQL은 Airflow가 원천 DB에서 바로 돌린다.

EMR에서는 Kotlin으로 쓴 Spark 잡과 마트 SQL이 돈다. 대표적인 작업은 아래와 같다.

| 배치 | 하는 일 |
|---|---|
| Iceberg 중복 제거 | 레이크 테이블에서 같은 이벤트를 지운다 |
| 세션 마트 | 로그를 세션 단위로 묶는다 |
| 원본 로그 변환 | S3의 Avro 원본을 일 단위 Parquet 로그로 만든다 |

클러스터가 쓴 양은 정규화 인스턴스 시간으로 본다. 인스턴스 크기별 가중치를 곱해 더한 값이라, 큰 인스턴스 한 시간이 작은 인스턴스 여러 시간으로 잡힌다.

## 클러스터를 계속 띄워 두면 안 되나

띄워 둘 수는 있다. 문제는 배치가 하루 중 정해진 몇 시간에 몰린다는 점이다. 상시 클러스터는 일이 없는 시간에도 마스터와 코어 노드 요금이 나간다. 잡마다 띄우면 클러스터가 떠 있는 동안(시작과 부트스트랩 포함)의 요금만 낸다.

잡끼리 섞이지 않는 점도 컸다. 클러스터 하나에 여러 잡을 올리면 YARN 큐를 나눠야 하고, 한 잡이 메모리를 다 쓰면 다른 잡이 같이 느려진다. 잡마다 클러스터를 따로 쓰니 인스턴스 크기와 Spark 설정을 잡에 맞게 고른다. 한 잡이 실패해도 다른 잡으로 번지지 않는다.

## 그럼 잃는 건 없나

시작이 늦다. 클러스터가 인스턴스를 받고 부트스트랩을 마칠 때까지 몇 분이 걸린다. 몇 초면 끝날 쿼리를 EMR로 보내면 기다리는 시간이 일하는 시간보다 길다. 그래서 짧은 조회는 Athena로 보고, 데이터를 크게 읽거나 테이블을 다시 쓰는 일만 EMR에 보낸다.

## Airflow는 클러스터를 어떻게 띄우나

클러스터 설정은 DAG마다 적지 않는다. 기본값을 담은 공용 EMR 생성 오퍼레이터 하나를 모든 DAG가 같이 쓴다. 릴리스 라벨, 로그를 남길 S3 경로, 태그, 일이 없으면 스스로 꺼지는 유휴 종료 시간이 여기 들어 있고, DAG는 잡 이름과 인자, 필요하면 인스턴스 크기만 넘긴다. EMR 릴리스나 태그 규칙을 바꿀 때는 이 오퍼레이터 파일 하나만 고친다.

클러스터는 스텝이 끝나도 바로 꺼지지 않게 띄운다. Airflow가 스텝을 하나씩 붙이기 때문에, 스텝 사이에 클러스터가 꺼지면 안 된다. 대신 DAG 마지막에 클러스터를 내리는 작업을 두고, 앞 단계가 실패해도 이 작업은 돌게 했다.

```mermaid
flowchart LR
    AF["Airflow DAG"] -->|"공용 오퍼레이터로 생성"| C["EMR 클러스터"]
    C -->|"Kotlin Spark 잡"| OUT["Hive 마트 · Iceberg"]
    C -->|"DAG 마지막 종료 작업"| T["클러스터 종료"]
    C -.->|"20분 유휴"| T
    L["알람 Lambda (주기 실행)"] -.->|"오래 남은 클러스터 확인"| C
```

## 잡이 끝났는데 클러스터가 안 내려가면

이 구조에서 비용이 새는 곳이 바로 여기다. 종료 작업은 앞 단계가 실패해도 돌지만, Airflow 자체가 멈추거나 재시작되면 그 작업이 실행되지 못하고 클러스터가 그대로 남는다. 일하지 않는 클러스터도 떠 있는 시간만큼 요금이 나간다.

그래서 두 겹으로 막는다. 첫째는 EMR의 유휴 자동 종료(auto-termination)다. 클러스터에 아무 일도 없는 상태가 정해진 시간 이어지면 EMR이 클러스터를 스스로 내린다. 공용 오퍼레이터의 기본값은 20분이고, 잡마다 바꿀 수 있다. Airflow가 죽어서 DAG 마지막의 종료 작업이 돌지 못해도, 20분 뒤에는 클러스터가 꺼진다. 짧게 잡으면 다음 단계를 준비하는 사이에 꺼질 수 있고, 길게 잡으면 그만큼 요금이 나간다.

유휴 종료는 클러스터가 정말 놀고 있을 때만 동작한다. 스텝이 멈춘 채 실행 중으로 남아 있으면 일하는 것으로 보여 꺼지지 않는다. 그래서 둘째로 EMR 알람용 Lambda가 주기적으로 돌며 오래 떠 있는 클러스터를 찾고, 있으면 Slack으로 알린다. 이 Lambda와 알람은 Terraform으로 관리하고, 다른 알람과 함께 [알람 글](/posts/data-platform-alarms/)에 정리했다.

## English summary

There is no long-running EMR cluster on this platform. Airflow starts a cluster for each Spark job and shuts it down when the job ends. I chose this because batch work runs only a few hours a day. Each job also gets its own cluster, so one job cannot slow down another. The downside is a few minutes of start-up time, so short queries go to Athena instead. Each cluster also shuts itself down after 20 minutes of idle time, and a Lambda regularly checks for clusters that did not shut down, because an idle cluster is where this design leaks money.

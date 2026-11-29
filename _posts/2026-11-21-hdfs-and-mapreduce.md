---
title: "HDFS와 MapReduce는 데이터 옆에서 계산하려고 만들어졌다"
date: 2026-11-21 06:01:00 +0900
categories: [Lakehouse & Storage, HDFS]
tags: [hdfs, namenode, mapreduce, erasure-coding, s3, concept]
description: "HDFS의 장점과 한계가 NameNode 메모리에 파일과 블록 정보가 모두 올라가는 구조에서 나온다는 점을 중심으로 HDFS와 MapReduce를 설명한다."
mermaid: true
---

HDFS에서 파일 하나를 더 만들 때 드는 비용은 디스크보다 NameNode(HDFS의 파일 목록과 위치를 들고 있는 서버) 메모리에 먼저 붙는다. 데이터 블록은 DataNode(블록을 자기 로컬 디스크에 저장하는 워커 서버) 수백 대에 흩어진다. 하지만 그 파일과 블록이 어디 있는지는 NameNode 한 프로세스의 메모리에 다 올라간다. HDFS의 장점과 한계는 거의 다 이 구조에서 나온다.

[Spark Streaming으로 HDFS에 쌓은 로그 파이프라인](/posts/spark-streaming-to-hive/)은 HDFS에 텍스트를 append하고, 임시 폴더 이름을 바꿔 끼우고, 작은 파일을 합치는 잡을 따로 뒀다. 그 세 동작이 HDFS 안에서 얼마짜리 일인지를 기준으로 구조를 따라간다.

버전은 Hadoop 3.5.0(2026년 4월 릴리스) 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| NameNode | 네임스페이스(디렉터리, 파일, 블록 목록)와 블록 위치를 메모리에 두는 마스터 |
| DataNode | 블록을 로컬 디스크에 저장하고 하트비트와 블록 리포트를 보내는 워커 |
| 블록 | 파일을 나눈 단위, `dfs.blocksize` 기본 128MB |
| fsimage, edit log | 네임스페이스 스냅숏 파일과 그 뒤의 변경 로그 |
| 체크포인트 | edit log를 fsimage에 합쳐 새 fsimage를 만드는 일, HA에서는 Standby가 한다 |
| 복제 계수 | 블록 복제본 수, `dfs.replication` 기본 3 |
| rack awareness | 복제본을 랙 두 곳에 나눠 두는 배치 규칙 |
| JournalNode, ZKFC | 공유 edit log 저장소, NameNode 장애 감지와 자동 failover 담당 |
| erasure coding | 복제 대신 패리티 블록으로 내구성을 얻는 Hadoop 3 방식 |
| shuffle | map 출력을 reducer별로 나눠 가져가고 키 순서로 병합하는 단계 |
| combiner, partitioner | map 쪽 부분 집계, 키를 reducer 번호로 바꾸는 함수 |

## NameNode는 메모리에 지도를 들고 있다

```mermaid
flowchart LR
  C["클라이언트"] -->|"메타데이터 요청"| A["Active NameNode"]
  A -->|"edit 기록 (과반)"| J["JournalNode x3"]
  J -->|"edit 읽기"| S["Standby NameNode<br/>체크포인트 담당"]
  Z["ZooKeeper"] --- F1["ZKFC"] --- A
  Z --- F2["ZKFC"] --- S
  C -->|"블록 쓰기와 읽기"| D1["DataNode"]
  D1 --> D2["DataNode"] --> D3["DataNode"]
  D1 -.->|"하트비트, 블록 리포트"| A
  D1 -.-> S
```

NameNode는 네임스페이스(디렉터리, 파일, 파일별 블록 목록)와 블록 맵(블록마다 어느 DataNode에 있는지)을 메모리에 둔다. 파일 열기, 이름 바꾸기, 목록 조회는 디스크를 거치지 않고 이 메모리에서 끝난다.

메모리는 프로세스가 죽으면 사라지니 디스크에도 남긴다. edit log(네임스페이스 변경을 하나씩 순서대로 적는 로그)에 변경을 먼저 남긴다. fsimage는 어느 시점의 네임스페이스 전체 스냅숏이다. NameNode가 재시작하면 fsimage를 읽고, 그 뒤의 edit를 다시 적용한다.

edit log가 길어지면 재시작이 느려진다. 그래서 체크포인트(edit log를 fsimage에 합쳐 새 fsimage를 만드는 일)로 둘을 합친다. `dfs.namenode.checkpoint.period`(기본 3600초)와 `dfs.namenode.checkpoint.txns`(기본 100만 건) 중 먼저 닿는 쪽이 체크포인트를 일으킨다.

블록이 어느 DataNode에 있는지는 fsimage에 없다. NameNode는 DataNode가 보내는 블록 리포트(자기가 가진 블록 목록)로 이 정보를 다시 채운다. 리포트는 DataNode가 시작할 때와 주기적으로(`dfs.blockreport.intervalMsec`, 기본 6시간) 온다.

그래서 NameNode는 시작 직후 safemode(읽기만 받고 복제와 삭제를 멈춘 상태)에 들어간다. 블록의 99.9%(`dfs.namenode.safemode.threshold-pct`)가 보고될 때까지 기다린다. 리포트가 덜 온 상태에서 복제를 시작하면, 아직 보고 안 된 블록을 잃어버린 것으로 착각해 불필요한 복제를 쏟아낼 수 있기 때문이다.

DataNode가 살아 있는지는 하트비트로 안다. 하트비트는 3초마다 온다. 끊기면 기본 설정에서 10분 30초 뒤에 그 노드를 죽은 것으로 보고, 그 노드에 있던 블록을 다른 노드에 다시 복제한다. 10분 30초는 재확인 간격 5분의 두 배(10분)에 하트비트 간격 3초의 10배(30초)를 더한 값이다.

## 작은 파일은 객체 수만큼 NameNode 힙을 쓴다

파일, 디렉터리, 블록은 NameNode 메모리에서 각각 객체 하나다. Cloudera 블로그의 경험칙은 객체당 약 150바이트다. 블록 하나짜리 파일 천만 개면 파일과 블록 객체 2천만 개로 3GB쯤 된다. 공식 수치가 아니라 힙 크기를 어림하는 값이다.

같은 1GB도 모양에 따라 객체 수가 크게 다르다.

| 1GB를 담는 방식 | 파일 객체 | 블록 객체 | 합계 |
|---|---|---|---|
| 128MB 파일 8개 | 8 | 8 | 16 |
| 1MB 파일 1,024개 | 1,024 | 1,024 | 2,048 |

1MB 파일이 디스크에서 128MB를 차지하지는 않는다. 블록은 실제 데이터 크기만큼만 쓴다. 비용은 다른 곳에 붙는다. 객체 수, 블록 리포트 크기, 파일마다 NameNode에 보내는 RPC다. 엔진별로 파일 수를 줄이는 방법은 [작은 파일 글](/posts/small-files-and-compaction/)에 정리했다.

위 파이프라인은 20초마다 새 파일을 만드는 대신 이벤트 시각 파일 끝에 append했다. 파일 수 쪽에서는 유리한 선택이다. 대신 작은 쓰기가 많아지고, 남은 파일은 합치기 잡이 정리했다.

## 쓰기는 파이프라인으로, 읽기는 가까운 복제본에서

쓰기에서 클라이언트는 NameNode에 새 블록을 요청하고 DataNode 세 곳의 목록을 받는다. 그다음 데이터는 세 노드를 줄지어 지나간다.

1. 클라이언트가 데이터를 64KB 패킷(`dfs.client-write-packet-size`)으로 잘라 첫 DataNode에 보낸다.
2. 첫 노드는 받은 패킷을 저장하면서 둘째 노드로 넘긴다. 둘째는 셋째로 넘긴다.
3. 확인 응답은 셋째, 둘째, 첫째 순서로 거꾸로 돌아온다.

중간 노드가 죽으면 파이프라인을 남은 노드로 다시 짜서 쓰기를 이어 간다. 모자란 복제본은 NameNode가 나중에 채운다.

다만 append나 hflush(아직 닫지 않은 파일의 데이터를 읽는 쪽에 보이게 내보내는 호출)를 한 블록은 다르게 처리한다. 기본 정책(`dfs.client.block.write.replace-datanode-on-failure.policy=DEFAULT`)에서는 이때 클라이언트가 새 DataNode를 파이프라인에 끼운다.

복제본 세 개의 자리는 rack awareness(복제본을 랙 두 곳에 나눠 두는 배치 규칙)가 정한다.

- 첫째: 쓰는 쪽이 DataNode면 그 노드, 아니면 같은 랙의 임의 노드에 둔다.
- 둘째: 다른 랙의 노드에 둔다.
- 셋째: 둘째와 같은 랙의 다른 노드에 둔다.

랙 하나가 통째로 꺼져도 복제본이 남는다. 랙 사이를 건너는 쓰기는 첫째에서 둘째로 갈 때 한 번뿐이다.

HDFS 파일은 한 번 쓰고 닫으면 append와 truncate 말고는 바꿀 수 없다. 한 시점에 writer는 하나다.

읽기에서는 NameNode가 블록 위치를 클라이언트와 가까운 순서로 정렬해 준다. 클라이언트는 그 DataNode에서 직접 읽는다. 데이터는 NameNode를 지나가지 않고, 체크섬이 맞지 않으면 다른 복제본으로 넘어간다.

data locality(데이터가 있는 노드에서 계산을 돌리는 것)는 이 위치 정보를 스케줄러가 쓰는 것이다. MapReduce와 Spark는 입력 split(태스크 하나가 맡는 데이터 조각)의 블록 위치를 받는다. 그리고 그 노드, 안 되면 그 랙에 태스크를 먼저 놓는다. Spark는 `spark.locality.wait`(기본 3초)만큼 더 가까운 자리를 기다린다. YARN이 그 자리에 컨테이너를 어떻게 주는지는 [Spark on YARN 자원 글](/posts/spark-on-yarn-resources/)에 있다.

## HA는 edit log를 JournalNode 과반에 나눠 쓴다

NameNode 하나로는 그 프로세스가 단일 장애점이다. 그래서 요청을 받는 Active와 대기하는 Standby, NameNode 둘을 둔다. Standby도 같은 네임스페이스를 들고 있어야 한다.

QJM(Quorum Journal Manager, edit log를 여러 JournalNode에 나눠 쓰고 과반이 받으면 성공으로 치는 방식) HA가 이 문제를 푼다. JournalNode는 edit log만 받아 저장하는 작은 서버다.

- Active는 변경을 JournalNode 과반에 기록한다. 과반(N개 중 절반보다 많은 수)이니 3대면 2대가 받아야 성공이다.
- Standby는 JournalNode에서 edit를 읽어 자기 네임스페이스에 적용한다.
- JournalNode는 최소 3개이고, N개면 (N-1)/2개 장애까지 견딘다.

DataNode가 두 NameNode 모두에 하트비트와 블록 리포트를 보내므로, Standby도 블록 위치를 이미 알고 있다. 이 구성에서 체크포인트는 Standby가 한다. Secondary NameNode를 따로 두면 설정 오류다.

Active가 죽었는지 판단해 Standby를 올리는 일(failover)은 ZKFC(ZooKeeper Failover Controller, NameNode 호스트마다 하나씩 도는 감시 프로세스)가 맡는다. 판단 근거는 ZooKeeper의 ephemeral znode(만든 세션이 끊기면 ZooKeeper가 자동으로 지우는 노드)다.

Active가 죽었을 때의 흐름은 이렇다.

1. 평소에 각 ZKFC는 로컬 NameNode의 상태를 주기적으로 확인하고, 건강한 동안 ZooKeeper 세션을 유지한다.
2. Active 쪽 ZKFC는 ephemeral lock znode를 쥐고 있다. 이것이 "지금 Active는 나"라는 표시다.
3. Active NameNode가 죽거나 그 호스트가 멈추면, 그 ZKFC의 세션이 끊긴다. ZooKeeper가 lock znode를 지운다.
4. Standby 쪽 ZKFC가 lock을 잡는다.
5. 필요하면 옛 Active를 fencing(낡은 쪽이 더는 끼어들지 못하게 막는 것. 예를 들어 옛 프로세스를 죽인다)한다.
6. 자기 NameNode를 Active로 올린다.

JournalNode는 writer를 하나만 받으므로 두 NameNode가 동시에 edit를 쓰지는 못한다. 그런데도 5단계의 fencing이 필요하다. 옛 Active는 자기가 밀려난 줄 모르고, 쓰기에 실패하기 전까지 낡은 읽기 결과를 클라이언트에 내줄 수 있기 때문이다.

자동 failover는 켜야 동작한다. `dfs.ha.automatic-failover.enabled`의 기본값은 false다.

아래 명령은 차례로 NameNode 상태를 묻고, 디렉터리의 블록 위치를 보여 주고, 다음 절의 erasure coding 정책을 건다.

```bash
# Hadoop 3.5.0
hdfs haadmin -getServiceState nn1          # active / standby
hdfs fsck /logs/2026-11-20 -files -blocks -locations
hdfs ec -setPolicy -path /archive -policy RS-6-3-1024k
```

## erasure coding은 저장 공간을 아끼고 append를 내준다

3복제는 저장 공간을 200% 더 쓴다. 1GB를 저장하면 디스크는 3GB를 쓴다.

erasure coding(복제 대신 패리티 블록으로 내구성을 얻는 방식)의 패리티는 데이터 블록들로 계산한 여분 블록이다. 일부 블록을 잃어도 남은 블록과 패리티로 원래 값을 다시 계산해 낼 수 있다.

Hadoop 3의 RS(6,3)이면 데이터 블록 6개에 패리티 3개를 붙인다. 9개 중 아무 3개를 잃어도 복구한다. 추가 공간은 3/6, 즉 50%다.

파일은 1MB 셀 단위로 블록 그룹에 줄무늬처럼 나뉘어 저장된다. 첫 1MB는 첫 블록에, 다음 1MB는 둘째 블록에 가는 식으로 6개 데이터 블록을 돌아가며 채운다.

기본으로 켜진 정책은 `RS-6-3-1024k` 하나다. 정책은 디렉터리에 걸고, 그 아래 새로 만드는 파일만 따른다. 기존 파일을 바꾸려면 복사해서 다시 써야 한다. 대가도 분명하다.

| 항목 | 3복제 | RS-6-3 |
|---|---|---|
| 추가 저장 공간 | 200% | 50% |
| 필요한 DataNode | 3 | 최소 9, 랙 장애까지 견디려면 랙 3개 이상 |
| append, truncate | 가능 | `IOException` (닫힌 파일에 NEW_BLOCK append만 허용) |
| hflush, hsync | 동작한다 | 아무 일도 하지 않는다 |
| 읽기 | 복제본 하나를 로컬에서 | 대부분 다른 노드와 랙에서, 복구에 CPU 사용 |

그래서 erasure coding은 잘 읽지 않는 warm, cold 데이터에 맞는다. 위 파이프라인처럼 같은 파일 끝에 계속 붙여 쓰는 경로는 3복제 디렉터리에 있어야 한다.

## S3는 rename이 복사이고 디렉터리가 없다

| 항목 | HDFS | S3 (S3A 커넥터) |
|---|---|---|
| 일관성 | NameNode 하나가 판단, 쓰고 닫으면 바로 보인다 | 2020년 12월부터 PUT, DELETE, LIST 모두 강한 read-after-write |
| rename | NameNode 메타데이터만 바꾸는 원자적 연산 | 객체마다 복사 후 삭제, 시간은 파일 수와 크기에 비례, 디렉터리 rename은 원자적이지 않다 |
| 디렉터리 | 실제 inode | 키 접두사를 디렉터리처럼 흉내 낸다 |
| 목록 조회 | NameNode 메모리 조회 | 요청당 키 1,000개씩 페이지로 받는 LIST |
| locality | 블록이 있는 노드에서 계산 가능 | 계산과 저장이 분리되어 locality가 없다 |
| 확장 한계 | NameNode 힙 | 접두사당 요청 속도 |

임시 경로에 쓰고 이름을 바꿔 끼우는 방식은 HDFS에서 싸다. 데이터는 움직이지 않고 NameNode의 트리만 바뀐다. 로그 파이프라인의 일 배치가 `_TMP` 경로에 쓰고 원래 폴더와 바꿔 끼운 것도 이 성질에 기댄다.

같은 방식을 S3에서 쓰면 모든 바이트를 다시 복사한다. 중간에 실패하면 반쯤 옮겨진 상태가 남는다.

그래서 S3에 직접 결과를 쓸 때는 rename에 기대지 않는 S3A committer(magic, staging)를 쓴다. S3A committer는 파일을 최종 위치에 완료하지 않은 multipart 업로드로 올려 두어 아직 보이지 않게 하고, 잡이 성공하면 그 업로드를 완료해 보이게 만드는 커밋 방식이다. Iceberg 같은 테이블 포맷은 커밋을 카탈로그의 포인터 교체로 옮겼다.

## MapReduce는 map과 reduce 사이를 정렬로 잇는다

MapReduce 잡은 map, shuffle, sort, reduce로 흐른다. 핵심은 같은 키의 값을 한 reducer에 모으는 일이다. 단어 세기라면 모든 map이 낸 `("hadoop", 1)`을 한 reducer가 받아야 합을 낼 수 있다.

map 하나의 출력이 reducer에 닿기까지는 이렇게 흐른다.

1. map이 레코드를 하나 낼 때마다 partitioner(키를 reducer 번호로 바꾸는 함수)가 이 레코드가 갈 reducer 번호를 정한다.
2. 레코드는 메모리 버퍼에 쌓인다. 버퍼 크기는 `mapreduce.task.io.sort.mb`로 정하고 기본 100MB다.
3. 버퍼가 80%(`mapreduce.map.sort.spill.percent`), 즉 80MB쯤 차면 로컬 디스크로 내려 쓴다. 이것이 spill이다. 이때 레코드를 reducer 번호별로 나누고, 그 안에서 키 순서로 정렬한다.
4. map이 끝나면 여러 spill 파일을 병합해 reducer 번호별로 키 정렬된 출력 파일 하나로 만든다.
5. 이 출력은 NodeManager 로컬 디렉터리(`yarn.nodemanager.local-dirs`)에 남는다. NodeManager의 `mapreduce_shuffle` 보조 서비스가 이것을 reducer에게 내준다.
6. reducer는 모든 map에서 자기 번호 몫을 가져온다(shuffle). 가져오면서 동시에 병합 정렬한다.
7. 정렬이 끝나면 같은 키의 값이 붙어 있으니, 키마다 값을 모아 reduce를 부른다. 최종 출력만 HDFS에 쓴다.

아래 코드는 단어 세기 잡 설정이다. 합산 클래스를 combiner와 reducer에 같이 쓰고, reducer를 4개 띄운다.

```java
// Hadoop 3.5.0 MapReduce API, 단어 세기
Job job = Job.getInstance(conf, "word count");
job.setMapperClass(TokenizerMapper.class);
job.setCombinerClass(IntSumReducer.class);       // map 쪽 부분 합
job.setReducerClass(IntSumReducer.class);
job.setPartitionerClass(HashPartitioner.class);  // 기본값과 같다
job.setNumReduceTasks(4);                         // 기본 1
```

combiner(map 쪽에서 미리 하는 부분 집계)는 정렬된 출력을 디스크에 쓸 때 값을 미리 줄여 shuffle 양을 줄인다. 한 map이 `("a", 1)`, `("a", 1)`, `("b", 1)`을 냈다면, combiner를 거친 뒤에는 `("a", 2)`, `("b", 1)` 두 개만 보낸다.

프레임워크는 combiner를 map과 reduce 태스크 양쪽에서 0번, 1번, 여러 번 부를 수 있다. 몇 번 불려도 결과가 같아야 하니, 합이나 최댓값처럼 교환·결합 법칙이 성립하는 연산이어야 한다.

평균은 그대로 쓰면 틀린다. 값 1, 2, 3의 평균은 2다. 그런데 combiner가 (1, 2)를 먼저 평균 내 1.5로 만들고 reducer가 1.5와 3을 평균 내면 2.25가 된다. 그래서 평균은 (합, 개수)를 넘기도록 바꿔야 한다. (3, 2)와 (3, 1)을 더하면 (6, 3), 6/3 = 2다.

기본 partitioner인 `HashPartitioner`는 키 해시를 reducer 수로 나눈 나머지를 쓴다. 파티션 수는 reducer 수와 같다. 한 키에 값이 몰리면 그 reducer 하나가 잡 전체를 붙잡는다.

## Spark가 MapReduce를 대신한 이유

MapReduce 잡 하나는 map 한 번과 reduce 한 번이다. 일이 여러 단계면 잡을 여러 개 이어야 한다.

예를 들어 주문과 고객을 조인하고, 고객 등급별로 합계를 내고, 합계 순으로 정렬한다고 하자. MapReduce로는 잡 세 개가 된다.

| 단계 | MapReduce 잡 | 중간 결과 |
|---|---|---|
| 조인 | 잡 1 | HDFS에 3복제로 쓴다 |
| 집계 | 잡 2, 잡 1 결과를 HDFS에서 읽는다 | 다시 HDFS에 3복제로 쓴다 |
| 정렬 | 잡 3, 잡 2 결과를 HDFS에서 읽는다 | 최종 결과만 남는다 |

잡 사이 중간 결과는 매번 HDFS에 3복제로 쓰였다가 다시 읽힌다. 위 예에서는 두 번이다. 반복 계산은 반복마다 이 비용을 낸다.

Spark는 연산 전체를 DAG(작업 단계와 그 사이의 의존 관계를 화살표로 이은 그래프. 되돌아가는 화살표가 없다) 하나로 받고, 셔플이 필요한 경계에서만 stage(셔플 없이 이어서 처리할 수 있는 연산 묶음)를 나눈다. 위 예라면 조인, 집계, 정렬 사이가 각각 셔플 경계가 된다.

stage 사이 셔플 파일은 MapReduce처럼 로컬 디스크에 남는다. 하지만 중간 결과를 HDFS에 복제해 쓰는 단계는 없다. 두 번 이상 읽는 데이터는 메모리에 cache할 수 있다. 그 실행 과정은 [Spark 실행 모델 글](/posts/spark-execution-model/)에 있다. Hive도 실행 엔진 기본값을 Tez로 옮겼고, 그 사정은 [Hive 테이블 글](/posts/hive-tables-serde-and-acid/)에 있다.

그래도 셔플의 뼈대는 Spark에도 그대로 남았다. map 쪽에서 파티션별로 정렬해 로컬 디스크에 쓰고, reduce 쪽이 자기 몫을 가져간다.

## 참고 자료

- Hadoop 3.5.0: [Releases](https://hadoop.apache.org/releases.html), [HDFS Architecture](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html), [hdfs-default.xml](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml), [HDFS HA with QJM](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html), [HDFS Erasure Coding](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-hdfs/HDFSErasureCoding.html)
- Hadoop 3.5.0 MapReduce: [MapReduce Tutorial](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html), [mapred-default.xml](https://hadoop.apache.org/docs/r3.5.0/hadoop-mapreduce-client/hadoop-mapreduce-client-core/mapred-default.xml), [JobConf Javadoc (combiner)](https://hadoop.apache.org/docs/r3.5.0/api/org/apache/hadoop/mapred/JobConf.html)
- Hadoop 3.5.0 S3A: [hadoop-aws](https://hadoop.apache.org/docs/r3.5.0/hadoop-aws/tools/hadoop-aws/index.html)
- AWS: [Amazon S3 data consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel), [S3 strong read-after-write consistency (2020-12-01)](https://aws.amazon.com/about-aws/whats-new/2020/12/amazon-s3-now-delivers-strong-read-after-write-consistency-automatically-for-all-applications/)
- Cloudera: [The Small Files Problem (2009)](https://www.cloudera.com/blog/technical/the-small-files-problem.html)
- Spark: [Configuration (spark.locality.wait)](https://spark.apache.org/docs/latest/configuration.html)

## English summary

HDFS keeps the whole namespace and block map in one NameNode's memory, while DataNodes hold 128MB blocks with three replicas spread over two racks. That design makes metadata operations like rename cheap and lets schedulers run tasks next to the data, but every file and block costs NameNode heap, roughly 150 bytes per object by Cloudera's rule of thumb. HA shares the edit log through a JournalNode quorum, and ZKFC with ZooKeeper handles automatic failover, while erasure coding in Hadoop 3 cuts storage overhead from 200% to 50% at the cost of append and locality. In my Spark Streaming log pipeline I appended to HDFS files and swapped a temp folder in by rename, both of which rely on HDFS semantics that S3 does not give. MapReduce wrote every intermediate job result back to HDFS, and Spark kept the same sort-based shuffle but removed those writes between steps.

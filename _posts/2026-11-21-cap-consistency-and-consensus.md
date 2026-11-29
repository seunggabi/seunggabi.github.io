---
title: "네트워크가 끊기면 분산 저장소는 무엇을 내주나"
date: 2026-11-21 06:02:00 +0900
categories: [Platform & Infra, Distributed Systems]
tags: [cap, pacelc, consistency, quorum, raft, zookeeper, cassandra, s3, concept]
description: "네트워크 분할 때 분산 저장소가 내주는 것을 CAP와 PACELC, 일관성 모델, 쿼럼과 합의로 설명하고 Cassandra, HBase, ZooKeeper, S3 사례로 비교한다."
---

Cassandra에 `CONSISTENCY ONE`으로 쓰고 곧바로 `ONE`으로 읽는다고 하자. `ONE`은 복제본(같은 데이터를 나눠 든 노드) 하나만 응답하면 성공으로 친다는 뜻이다. 읽기가 쓰기를 받지 못한 다른 복제본에 닿으면 옛 값이 나올 수 있다. 기본 설정의 HBase에서는 같은 일이 생기지 않는다.

둘 다 정상 동작이다. 차이는 두 가지에서 나온다. 저장소가 어떤 일관성 모델을 약속했는지, 그리고 복제본 몇 개가 응답해야 성공으로 치는지다. CAP은 이 질문 중 네트워크가 끊긴 동안의 선택만 답한다.

버전은 Cassandra 5.0.9, ZooKeeper 3.9.7, Kafka 4.4.0, 2026년 11월의 Amazon S3 기준이다.

## 핵심 키워드

| 키워드 | 한 줄 뜻 |
|---|---|
| CAP | 메시지가 사라질 수 있는 네트워크에서는 원자적 읽기·쓰기와 모든 요청에 대한 응답을 함께 보장할 수 없다는 정리 |
| 분할 내성(P) | 노드 사이 메시지가 사라질 수 있다는 전제. 설계자가 고를 수 없다 |
| PACELC | 분할 때는 가용성과 일관성, 평소에는 지연과 일관성 사이에서 고른다 |
| linearizability | 모든 연산이 호출과 응답 사이 한 순간에 실행된 것처럼 보인다. CAP의 C |
| sequential consistency | 모두가 같은 전체 순서를 보지만, 그 순서가 실제 시각을 따르지 않아도 된다 |
| causal consistency | 인과 관계로 이어진 연산만 모두에게 같은 순서로 보인다 |
| read-your-writes | 한 세션은 자기가 쓴 값 이후를 읽는다 |
| eventual consistency | 새 쓰기가 멈추면 결국 모든 복제본이 같은 값을 돌려준다 |
| quorum, R + W > N | 읽기와 쓰기에 응답하는 복제본 집합이 반드시 겹치도록 정한 수 |
| 합의(consensus) | 노드들이 하나의 로그 순서에 동의하는 일. Raft, ZAB, Paxos |
| 리더 기반, 리더리스 | 쓰기를 리더 한 곳이 받는지, 여러 복제본이 모두 받는지 |
| term, epoch | 리더 임기 번호. 낡은 리더의 요청을 걸러 내는 기준 |

## CAP은 분할이 난 동안에만 고르는 문제다

Gilbert와 Lynch(2002)가 증명한 정리는 범위가 좁다. 세 글자의 뜻부터 정확히 보면 이렇다.

- C는 원자적 읽기·쓰기 레지스터, 지금 말로 linearizability다. linearizability는 모든 연산이 하나의 시간선 위 한 점에서 순서대로 일어난 것처럼 보이는 것이다. 끝난 쓰기는 그 뒤 모든 읽기에 보인다. 예를 들어 x = 1 쓰기가 응답을 받은 뒤에 시작한 읽기는 누가 어느 노드에서 하든 1 이상을 봐야 한다.
- A는 장애가 없는 노드가 받은 요청은 모두 결국 응답을 받는다는 뜻이다.
- P는 노드 사이 메시지가 얼마든지 사라질 수 있다는 가정이다.

이런 네트워크에서 C와 A를 함께 보장하는 알고리즘은 없다. 증명은 노드 두 개로 충분하다.

1. 처음에 노드 p1과 p2 모두 x = 0이다.
2. 네트워크가 끊겨 p1과 p2 사이 메시지가 모두 사라진다.
3. 클라이언트가 p1에 x = 1을 쓴다. A를 지키려면 p1은 p2의 확인 없이 성공을 돌려줘야 한다.
4. 다른 클라이언트가 p2에서 x를 읽는다. p2는 3번 쓰기를 전해 듣지 못했다.
5. p2가 바로 답하면 0을 준다. 끝난 쓰기가 안 보이니 C가 깨진다. 연결이 돌아올 때까지 기다리면 답이 영영 없을 수 있으니 A가 깨진다.

p2가 어떤 알고리즘을 쓰든 3번이 있었는지 알 방법이 없다는 것이 증명의 핵심이다.

### P는 고르는 항목이 아니다

그래서 P는 셋 중 하나로 고르는 항목이 아니다. 노드가 둘 이상이고 그 사이가 네트워크라면 메시지는 사라진다. "CA 시스템"은 노드가 하나라는 말이거나, 분할이 나면 정확성을 포기한다는 말이다.

Brewer도 2012년 글에서 "셋 중 둘"이라는 표현이 오해를 부른다고 했다. 분할이 없는 동안에는 C와 A를 함께 가질 수 있다. 선택은 분할이 난 동안에만 필요하다.

CAP의 A는 운영에서 말하는 가용성보다 엄격하다. 과반(N개 중 절반보다 많은 수. 5대면 3대) 투표를 쓰는 시스템에서 소수 쪽 노드는 요청을 거절하므로 CAP 정의로는 가용하지 않다. 그래도 과반 쪽은 계속 읽기와 쓰기를 받는다. 5대가 3대와 2대로 갈라지면 3대 쪽은 정상이다. CP로 분류되는 시스템이 장애 중에도 대부분의 요청을 처리하는 이유다.

## PACELC는 평소의 지연까지 묻는다

CAP은 분할이 없을 때에 대해 말하지 않는다. Abadi(2012)는 많은 시스템이 일관성을 낮추는 진짜 이유가 분할보다 지연이라고 봤다.

복제본 여러 곳의 확인을 기다리는 비용은 장애가 없어도 요청마다 낸다. 복제본 3곳 중 2곳의 확인을 기다리면, 응답은 둘째로 빠른 노드만큼 늦어진다. 이 평소의 선택까지 묶은 것이 PACELC다. 분할(P)이 나면 가용성(A)과 일관성(C) 중에, 그렇지 않으면(E) 지연(L)과 일관성(C) 중에 고른다.

분류는 설정에 따라 움직인다. 연산마다 consistency level(몇 개 복제본의 응답을 기다릴지)을 바꾸는 Cassandra는 한 클러스터 안에서도 EL과 EC가 섞인다.

| 시스템 (2012년 기본 설정) | 분류 | 근거 |
|---|---|---|
| Dynamo, Cassandra, Riak | PA/EL | 분할 때는 가용성, 평소에는 지연을 위해 일관성을 낮춘다. R + W를 올리면 EC 쪽으로 간다 |
| BigTable, HBase | PC/EC | 키 범위 하나를 서버 하나가 맡는다 |
| VoltDB/H-Store, Megastore | PC/EC | 완전한 ACID를 위해 지연과 가용성을 낸다 |
| PNUTS | PC/EL | 평소에는 지연을 고르고, 분할 때는 가용성을 낸다 |
| MongoDB | PA/EC | 평소에는 일관적이고, 주 노드가 분할되면 복제 안 된 쓰기를 rollback 디렉터리로 뺀다 |

## 일관성 모델은 무엇을 약속하는지로 나눈다

"강한 일관성"은 여러 모델을 뭉뚱그린 말이다. 보통은 쓰기가 성공했다고 응답한 뒤에는 누가 읽어도 그 값이나 더 새 값을 보는 것을 뜻한다. 모델마다 약속의 크기가 다르다. 아래로 갈수록 약속이 약하고, 약한 모델일수록 분할 중에도 응답하기 쉽다.

| 모델 | 약속 | 정의한 곳 |
|---|---|---|
| linearizability | 연산마다 호출과 응답 사이 한 시점이 있고, 결과는 그 시점 순서대로 하나씩 실행한 것과 같다 | Herlihy, Wing (1990) |
| sequential | 모두가 같은 전체 순서를 보고 각 프로세스 안의 순서는 지킨다. 실제 시각과는 어긋나도 된다 | Lamport (1979) |
| causal | 인과로 이어진 쓰기는 모두가 같은 순서로 본다. 동시 쓰기의 순서는 노드마다 달라도 된다 | Ahamad 외 (1995) |
| read-your-writes | 세션 안에서 내 쓰기 이후를 읽는다. 다른 세션의 쓰기는 약속하지 않는다 | Terry 외 (1994) |
| eventual | 새 쓰기가 없으면 결국 모든 복제본이 마지막 값을 돌려준다 | Vogels (2009) |

위 두 줄의 차이는 작은 예로 보인다. A가 x = 1을 쓰고 응답을 받았다. 그 뒤 B가 x를 읽어 0을 봤다. linearizability에서는 틀린 결과다. sequential에서는 "B의 읽기가 A의 쓰기보다 앞에 놓인 순서"를 모두가 똑같이 보기만 하면 허용된다. 실제 시각을 따지지 않기 때문이다.

### ZooKeeper는 쓰기와 읽기의 모델이 다르다

ZooKeeper는 한 시스템 안에서 두 모델이 갈리는 예다. 쓰기는 리더(쓰기를 먼저 받아 순서를 정하고 다른 복제본에 넘기는 노드)가 순서를 정하고 quorum(복제본 N개 중 정해진 수 이상이 응답해야 성공으로 치는 규칙)이 확인한다. 그래서 쓰기는 linearizable이다.

읽기는 클라이언트가 붙은 서버가 바로 답한다. 그 서버가 다른 클라이언트의 최신 쓰기를 아직 못 받았을 수 있다. 한 클라이언트의 업데이트는 보낸 순서대로 적용된다. 다른 클라이언트의 쓰기를 반드시 봐야 하는 읽기라면 그 앞에 `sync()`를 부른다. `sync()`는 붙은 서버가 리더를 따라잡을 때까지 기다리게 한다.

## R + W > N은 겹침을 보장할 뿐이다

Dynamo(2007)는 quorum으로 일관성과 지연을 조절한다. 키마다 복제본 N개를 두고, 읽기에는 R개, 쓰기에는 W개의 응답을 요구한다.

R + W > N이면 읽기와 쓰기가 적어도 한 복제본에서 겹친다. N = 3, W = 2, R = 2라면 쓰기를 받은 두 노드와 읽은 두 노드 중 적어도 하나는 같은 노드다. 그 노드가 새 값을 들고 있으니 읽기가 새 값을 만난다.

지연은 R개(W개) 중 가장 느린 노드가 정한다. 그래서 R과 W는 보통 N보다 작게 둔다.

원래 Dynamo는 sloppy quorum(원래 맡은 노드가 죽었으면 다른 건강한 노드가 대신 받아 주는 quorum)을 썼다. 장애 중에는 선호 목록에서 건강한 앞쪽 N개 노드에 쓴다. 대신 받은 노드는 hinted handoff로 원래 노드가 돌아오면 데이터를 돌려준다. 그동안 읽기는 원래 노드들을 볼 수 있으니 겹침이 깨질 수 있다.

### Cassandra의 consistency level

Cassandra 5.0에서 `QUORUM`은 복제본의 과반(RF/2 + 1, 나눗셈은 버림)이다. RF는 복제 계수, 곧 키 하나를 몇 노드에 둘지다.

쓰기는 consistency level과 상관없이 모든 복제본으로 간다. level은 코디네이터(요청을 받아 복제본들에 나눠 보내는 노드)가 기다릴 응답 수만 정한다. hint는 `ANY`에서만 응답으로 친다. RF가 3일 때 조합은 이렇다.

| 쓰기 | 읽기 | W + R | 겹침 | 복제본 1대가 내려가면 |
|---|---|---|---|---|
| ONE | ONE | 2 | 보장 안 됨 | 둘 다 성공 |
| QUORUM | QUORUM | 4 | 보장 | 둘 다 성공 |
| ALL | ONE | 4 | 보장 | 쓰기 실패 |

### 겹쳐도 linearizable은 아니다

겹친다고 linearizable이 되지는 않는다. 쓰기가 모든 복제본으로 나가기 때문이다. `QUORUM` 응답을 못 받아 실패한 쓰기도 도착한 복제본에는 남는다.

1. 복제본 A, B, C 중 A에만 x = 1이 도착하고 쓰기는 실패로 끝난다.
2. 읽기 하나가 B, C를 고르면 0을 본다.
3. 다음 읽기가 A, B를 고르면 1을 본다.

실패한 쓰기가 보였다 안 보였다 한다. 읽기가 그 복제본을 포함하는지에 따라 달라진다.

같은 칸에 대한 동시 쓰기는 타임스탬프로 마지막 쓰기가 이긴다. 그래서 클라이언트나 코디네이터의 시계에 기대고, NTP 같은 시간 동기화가 필요하다. Abadi도 R + W > N으로는 Gilbert와 Lynch의 일관성에 이르지 못한다고 봤다.

비교 후 쓰기가 필요하면 `IF` 조건을 붙인 lightweight transaction(조건을 확인하고 쓰는 일을 복제본들이 합의로 처리하는 쓰기)을 쓴다. Paxos를 거치므로 일반 쓰기보다 비싸다.

아래 예는 앞부분에서 `QUORUM`으로 쓰고 읽어 겹침을 보장하고, 뒷부분에서 `IF NOT EXISTS`로 "없을 때만 넣기"를 Paxos로 처리한다.

```sql
-- cqlsh, Apache Cassandra 5.0.9, 노드 3대
CREATE KEYSPACE shop
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};
CREATE TABLE shop.coupon (code text PRIMARY KEY, owner text);

CONSISTENCY QUORUM;          -- 읽기와 쓰기 모두 2개 응답, 2 + 2 > 3
INSERT INTO shop.coupon (code, owner) VALUES ('A1', 'u1');
SELECT owner FROM shop.coupon WHERE code = 'A1';

SERIAL CONSISTENCY SERIAL;   -- IF 조건은 Paxos로 처리한다
INSERT INTO shop.coupon (code, owner) VALUES ('A2', 'u2') IF NOT EXISTS; -- 결과의 [applied]로 성공 여부를 본다
```

## 리더 기반 복제와 합의는 순서를 한 곳에서 정한다

쓰기 순서를 누가 정하느냐로 복제 방식이 나뉜다.

리더 기반 복제는 리더 하나가 쓰기를 받아 순서를 정하고, 팔로워가 그 순서를 따라간다. 리더리스 복제는 어느 복제본이든 코디네이터를 거쳐 쓰기를 받는다. 충돌은 Dynamo의 vector clock(노드별 쓰기 횟수를 묶은 버전 표시)이나 Cassandra의 타임스탬프로 푼다.

리더 기반에서 어려운 부분은 리더가 죽었을 때다. 다음 리더가 누구인지 모두가 동의해야 하고, 그 리더가 커밋된 쓰기를 잃지 않아야 한다. 이것이 합의 문제다. Raft(Ongaro, Ousterhout 2014)는 이렇게 푼다.

- 시간은 term(리더 임기 번호)으로 나뉜다. 팔로워가 election timeout 동안 리더 소식을 못 들으면 term을 올리고 후보가 된다. timeout을 무작위로 잡아(논문 예시 150~300ms) 여럿이 동시에 후보가 되어 표가 갈리는 일을 줄인다.
- 후보는 전체 서버 과반의 표를 받아야 리더가 된다. 서버는 term마다 한 표만 주고, 자기 로그가 후보보다 최신이면 표를 주지 않는다. 커밋된 항목은 과반에 있고, 새 리더도 과반의 표를 받았으니 둘은 적어도 한 노드에서 겹친다. 그 노드가 낡은 후보를 거절하므로 커밋된 항목은 이후 모든 리더의 로그에 있다.
- 리더가 현재 term에 만든 항목을 과반에 복제하면 커밋된다. 이전 term의 항목은 복제본 수를 세어 커밋하지 않고, 현재 term 항목이 커밋될 때 함께 커밋된다.
- 2f + 1대가 f대 장애를 견딘다. 5대면 2대다. 남은 3대가 아직 과반이기 때문이다.
- 리더에서 읽는다고 바로 linearizable은 아니다. 분할 때문에 이미 다른 리더가 뽑혔는데 옛 리더만 그 사실을 모를 수 있다. 그래서 새 리더는 term 시작에 빈 no-op 항목을 커밋해 이전 term 항목까지 확정한다. 읽기에 답하기 전에는 과반과 하트비트를 주고받아 자기가 아직 리더인지 확인한다. 이 확인을 시계를 믿는 lease로 대신할 수도 있다.

### ZooKeeper의 ZAB

ZooKeeper의 ZAB도 같은 뼈대다. 리더가 제안을 보내고 quorum이 확인하면 커밋한다. 트랜잭션 ID(zxid)는 두 부분으로 이뤄진다. 리더가 바뀔 때 올라가는 epoch와, 그 epoch 안에서 올라가는 카운터다. 새 리더는 quorum의 팔로워가 자기와 동기화된 뒤에야 활성화된다.

### Kafka의 KRaft

Kafka는 메타데이터(토픽, 파티션 리더 같은 클러스터 정보)를 컨트롤러 노드 몇 대가 합의로 관리한다. 이 방식이 KRaft다. 뼈대는 Raft와 같고, 리더가 데이터를 넘기는 방향이 다르다.

Raft의 리더는 AppendEntries 요청으로 팔로워에게 로그를 밀어 넣는다. KRaft에서는 반대로 voter(투표권이 있는 컨트롤러 노드)가 Fetch 요청으로 리더에게서 끌어온다. 이 Fetch가 리더 생존 확인도 겸한다. 일정 시간 안에 Fetch가 성공하지 못하면 voter는 리더가 죽었다고 보고 선거를 시작한다. 그 시간이 `controller.quorum.fetch.timeout.ms`다. KIP-595는 이 프로토콜을 "Raft 방언"이라 부른다.

이름도 Kafka 식으로 바뀐다. term은 epoch, 로그 index는 offset이라 부른다.

커밋 기준은 high watermark다. high watermark는 voter 과반에 복제된 가장 큰 오프셋이다. 새 리더는 자기 epoch의 control record(데이터가 아니라 리더 교체 같은 제어 정보를 적은 레코드)를 먼저 쓰고, 그 전에는 high watermark를 올리지 않는다. Raft의 no-op과 같은 장치다.

과반 투표는 메타데이터 quorum에만 쓴다. 데이터 파티션은 ISR(리더를 제때 따라오고 있는 복제본 묶음)로 복제한다. ISR 방식은 f + 1대로 f대 장애를 견디며, 자세한 내용은 [Kafka 복제와 ISR 글](/posts/kafka-replication-and-isr/)에 있다.

## 실제 시스템을 이 축에 놓으면

| 시스템 | 복제 방식 | 기본 일관성 | 분할이나 장애 때 |
|---|---|---|---|
| HBase | 리전마다 RegionServer 하나 | 행 단위 강한 일관성 | 죽은 서버의 리전은 복구까지 읽기와 쓰기 불가 |
| Cassandra 5.0 | 리더리스, RF개 복제본 | 연산마다 consistency level로 조절 | level을 채울 복제본이 닿으면 응답 |
| Kafka 4.4 파티션 | 리더와 ISR | 컨슈머는 high watermark까지만 읽는다 | ISR이 `min.insync.replicas`보다 적으면 `acks=all` 쓰기 거절 |
| KRaft, ZooKeeper 3.9 | 과반 합의 | 쓰기 linearizable | 과반이 있는 쪽만 쓰기를 받는다 |
| Amazon S3 | 관리형 | 객체 PUT, DELETE 뒤 GET, LIST가 새 상태를 본다 | 내부 구조는 공개하지 않는다 |

### HBase

HBase는 키 범위(리전) 하나를 RegionServer 하나가 맡는다. 한 행의 읽기와 쓰기가 늘 한 서버를 거치니 행 단위로 강하다. 그 이유와 장애 복구 과정은 [HBase 쓰기와 읽기 경로 글](/posts/hbase-read-write-path/)에 있다.

[연말 결산 Spark 글](/posts/year-end-recap-spark/)의 잡은 사용자마다 HBase 행 하나에 결과를 썼다. API는 사용자 결과를 그 행에 대한 `Get` 한 번으로 읽었다. 사용자 결과 읽기가 행 하나 안에서 끝나므로 HBase의 행 단위 보장 안에 들어가는 구조다.

### S3

S3는 2020년 12월 1일부터 strong read-after-write consistency를 준다. 방금 쓴 객체를 바로 읽으면 쓴 값을 보고, LIST에도 바로 나온다는 뜻이다. 그 전에는 덮어쓰기와 LIST가 늦게 반영될 수 있었다. 그래서 EMR은 EMRFS consistent view로, Hadoop은 S3Guard로 일관성 층을 덧댔다.

지금도 남는 한계가 있다.

- 같은 키에 동시에 PUT하면 타임스탬프가 늦은 쪽이 이긴다. S3는 동시 writer를 위한 객체 락을 주지 않는다.
- 키 여러 개를 원자적으로 바꾸는 방법이 없다.
- 버킷 설정은 최종 일관성(쓰기가 멈추면 언젠가 모든 복제본이 같은 값이 되지만, 그 전에는 옛 값을 볼 수 있는 것)이다. 그래서 버전 관리를 처음 켠 뒤에는 15분 기다렸다가 쓰기를 권한다.

테이블 포맷이 커밋의 원자성을 S3가 아닌 카탈로그 포인터 교체에서 얻는 이유다. 그 구조는 [Iceberg 카탈로그와 커밋 글](/posts/iceberg-catalogs-and-commits/)에 있다.

## 참고 자료

- [Gilbert, Lynch. Brewer's conjecture and the feasibility of consistent, available, partition-tolerant web services. SIGACT News, 2002](https://doi.org/10.1145/564585.564601)
- [Brewer. CAP twelve years later: How the "rules" have changed. IEEE Computer, 2012](https://doi.org/10.1109/MC.2012.37)
- [Abadi. Consistency Tradeoffs in Modern Distributed Database System Design. IEEE Computer, 2012](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf)
- [Herlihy, Wing. Linearizability: a correctness condition for concurrent objects. ACM TOPLAS, 1990](https://doi.org/10.1145/78969.78972)
- [Lamport. How to Make a Multiprocessor Computer That Correctly Executes Multiprocess Programs. IEEE TC, 1979](https://doi.org/10.1109/TC.1979.1675439)
- [Ahamad et al. Causal memory: definitions, implementation, and programming. Distributed Computing, 1995](https://doi.org/10.1007/BF01784241)
- [Terry et al. Session guarantees for weakly consistent replicated data. PDIS, 1994](https://doi.org/10.1109/PDIS.1994.331722)
- [Vogels. Eventually consistent. CACM, 2009](https://doi.org/10.1145/1435417.1435432)
- [DeCandia et al. Dynamo: Amazon's Highly Available Key-value Store. SOSP, 2007](https://www.allthingsdistributed.com/files/amazon-dynamo-sosp2007.pdf)
- [Ongaro, Ousterhout. In Search of an Understandable Consensus Algorithm. USENIX ATC, 2014](https://raft.github.io/raft.pdf)
- [Junqueira, Reed, Serafini. Zab: High-performance broadcast for primary-backup systems. DSN, 2011](https://doi.org/10.1109/DSN.2011.5958223)
- [Apache Cassandra 5.0 Dynamo (replication, consistency levels)](https://cassandra.apache.org/doc/5.0/cassandra/architecture/dynamo.html)
- [Apache Cassandra 5.0 CQL Data Manipulation (IF conditions, timestamps)](https://cassandra.apache.org/doc/5.0/cassandra/developing/cql/dml.html)
- [ZooKeeper 3.9 Programmer's Guide (Consistency Guarantees)](https://zookeeper.apache.org/doc/current/zookeeperProgrammers.html)
- [ZooKeeper 3.9 Internals (atomic broadcast)](https://zookeeper.apache.org/doc/current/zookeeperInternals.html)
- [KIP-595: A Raft Protocol for the Metadata Quorum](https://cwiki.apache.org/confluence/display/KAFKA/KIP-595%3A+A+Raft+Protocol+for+the+Metadata+Quorum)
- [Apache Kafka 4.4 Design: Replication](https://kafka.apache.org/44/design/design/)
- [Amazon S3 data consistency model](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel), [Amazon S3 now delivers strong read-after-write consistency (2020-12-01)](https://aws.amazon.com/about-aws/whats-new/2020/12/amazon-s3-now-delivers-strong-read-after-write-consistency-automatically-for-all-applications)

## English summary

The CAP theorem, as proved by Gilbert and Lynch, says that when the network can lose messages, no system can give both linearizable reads and writes and a reply to every request. So partition tolerance is a given, and the real choice only appears during a partition. PACELC adds the everyday trade-off between latency and consistency, which every request pays even without failures. Quorums with R + W > N make read and write sets overlap but do not make Cassandra linearizable, because failed writes can linger and concurrent writes are resolved by timestamps. Raft, ZAB, and Kafka's KRaft instead agree on one log order through a majority and terms or epochs. My year-end recap jobs wrote one HBase row per user and the API read each user's results with one Get on that row, which stays inside HBase's per-row guarantee. The trade-off is the same everywhere: one owner per key or a majority vote buys consistency, and the price is waiting during failover or refusing requests on the minority side.

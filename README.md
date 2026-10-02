# RabbitMQ Order Pipeline

> 이 문서는 [README.en.md](README.en.md)(영어 원문)의 한글 번역본입니다. 명령,
> 설정 값, 로그·측정 출력은 원문 그대로 두었고 설명 문장과 코드 블록 안의 주석만
> 번역했습니다. 원문이 갱신되면 이 문서도 함께 갱신해야 합니다.

RabbitMQ가 Kafka와 무엇을 다르게 하는지 배우려고 만든 주문 파이프라인입니다.
도메인은 OpenTelemetry 데모와 일부러 똑같이 맞췄습니다 — 주문이 들어오고 독립적인
여러 서비스가 그에 반응합니다 — 그래서 흥미로운 차이는 전부 비즈니스 로직이 아니라
메시징 쪽에 있습니다.

```text
   POST /orders
        │
        ▼
   ┌──────────┐  same transaction   ┌──────────────┐
   │ producer │────────────────────▶│ orders +     │
   │   (Go)   │                     │ outbox (pg)  │
   └────┬─────┘                     └──────────────┘
        │ dispatcher: publisher confirms
        ▼
  ╔═══════════════╗  order.#         ┌──────────────────┐
  ║ orders        ║─────────────────▶│ accounting       │ Kotlin
  ║ topic exchange║                  │ retry ladder     │──▶ postgres
  ╚═══════════════╝  order.placed.#  ├──────────────────┤
        │  │        ────────────────▶│ notify           │ C#
        │  │  order.#                └──────────────────┘
        │  └──────────▶ orders.stream  (kept, not consumed: make replay)
        │                                    │ reject
        │  ┌─────────────────────────────────┘
        ▼  ▼
  ╔═══════════════╗
  ║ orders.dead   ║──▶ orders.dead queue
  ╚═══════════════╝
```

언어는 세 개, 데모와 같은 구성입니다: **Go** 프로듀서, **Kotlin** 컨슈머,
**C#** 컨슈머.

## 빠른 시작

```sh
make build
make start

make place-order        # 평범한 주문       → accounting + notify
make place-high-value   # 금액 500 초과     → order.placed.high_value 로 라우팅
make place-retrying     # 두 번 실패        → 재시도 사다리를 타고 결국 성공
make place-poison       # 파싱 불가         → dead letter 큐로 reject

make topology           # 브로커가 지금 무엇을 라우팅하고 있는가
make counts             # 기록된 주문 / 발행된 것 / 저장된 것
make logs
make verify             # 브로커 재시작을 끼운 무손실 테스트
```

흐름 제어(아래)에는 별도의 명령이 있습니다.

```sh
make start-scaled       # 컨슈머마다 CONSUMER_REPLICAS 개
make burst              # N=60 주문을 한꺼번에 — 나눠 가질 백로그를 만든다
make distribution       # 누가 일을 했는가
make consumers          # 브로커가 활성으로 보는 컨슈머 수
make compare-prefetch   # 컨슈머가 느릴 때 큰 prefetch 가 무엇을 잃게 하는가
make compare-priority   # NOTIFY_MAX_PRIORITY 필요, 아래 참고
make reset-topology     # 큐를 삭제해 변경한 argument 가 적용되게 한다
```

클러스터도 마찬가지입니다.

```sh
make start-cluster      # 노드 3개
make cluster            # 리더, 멤버, 알람
make kill-node          # NODE=rabbitmq2 로 대상 지정
make revive-node
make alarm-on           # 메모리 알람을 강제로 발생, make alarm-off 로 해제
make replay-dead        # orders.dead 를 컨슈머로 shovel
make grow-queues        # 멤버가 부족한 큐에 멤버를 추가
make reliability        # 모든 시나리오를 대조, ORDERS= 와 DWELL= 로 조절
make stream             # 스트림이 무엇을 담고 있는가
make replay FROM=first  # 어디서부터든 다시 읽기
make compare-stream     # 큐 대 스트림, 끝에서 끝까지
make partition          # 노드를 모두 살려둔 채로 클러스터를 쪼갠다
make partition-status
make heal
make disk-alarm-on      # 나머지 알람, make disk-alarm-off 로 해제

make start-traced       # http://localhost:16686 에 Jaeger 추가
make trace ARGS=--longest
```

관리 UI는 <http://localhost:15672> (`demo` / `demo`), Prometheus 메트릭은
<http://localhost:15692/metrics> 에 있습니다.

## Kafka와 무엇이 다른가

| | Kafka | 여기서의 RabbitMQ |
| --- | --- | --- |
| ack 단위 | 오프셋 커밋, 한 번에 배치 단위 | 메시지 하나씩 |
| 재처리 | 오프셋을 되돌린다 | 큐에서는 불가능 — 그러나 **스트림**은 로그이고, 다시 읽을 수 있다 |
| 라우팅 | 컨슈머가 가져온 것을 스스로 걸러낸다 | 브로커가 키로 라우팅해 큐에 넣는다 |
| 재시도 | 애플리케이션이 직접 만든다 | dead letter exchange 와 TTL 큐 |
| 순서 | 파티션 단위 | 큐 단위 |
| 내구성 | 복제와 in-sync 레플리카 | quorum 큐 (Raft) |
| 백프레셔 | 파티션 단위, 프로듀서는 에러를 받는다 | 브로커 전체, 퍼블리셔는 아무것도 듣지 못한다 |
| 실패한 것 재생 | 오프셋을 뒤로 옮긴다 | shovel 로 메시지를 옮긴다 |
| 흐름 제어 | `max.poll.records` | `basic.qos` prefetch |
| 컨슈머 확장 | 파티션 수가 상한 | 레플리카를 늘리면 되고, 큐는 상관하지 않는다 |
| 확장하면서 엄격한 순서 | 파티션당 컨슈머 하나 | `x-single-active-consumer`, 나머지는 대기 |
| 보존 | 시간이나 크기로 유지되는 로그 | 큐에는 없음, 스트림은 수명과 크기로 유지 |

이 중 파급이 가장 넓은 것은 **재처리**입니다. Kafka에서는 배치를 잘못 처리한 컨슈머의
오프셋을 뒤로 옮길 수 있습니다. RabbitMQ *큐*에는 되돌릴 로그가 없으므로, 잃어서는
안 되는 것은 발행 전에 어딘가에 durable 하게 남아 있어야 합니다 — 이 프로젝트가
outbox를 나중에 덧붙이지 않고 처음부터 두고 시작하는 이유입니다.

다만 RabbitMQ에도 로그는 있습니다. 아래 마지막 절에서 다루는 **스트림**입니다.
스트림이 큐를 대체하지도, outbox를 불필요하게 만들지도 않지만, 여기서 두 번 읽을 수
있는 유일한 것입니다.

## 각 조각이 어떻게 동작하는가

### outbox (프로듀서가 요청 경로에서 발행하지 않는 이유)

`POST /orders` 는 주문과 그 이벤트를 하나의 트랜잭션으로 Postgres에 쓰고 `202` 를
반환합니다. 별도의 dispatcher가 아직 발행되지 않은 행을 claim 하고
(`FOR UPDATE SKIP LOCKED`) 발행한 뒤, 브로커가 confirm 을 준 다음에야 발행 완료로
표시합니다.

요청 경로에서 발행하면 되돌릴 방법이 없는 실패 구간이 둘 생깁니다. 커밋한 뒤 발행
전에 죽거나(재생할 로그가 없으니 이벤트는 영구 유실), 발행한 뒤 커밋에 실패하는
경우(존재하지 않는 주문에 대한 이벤트)입니다. outbox는 둘 다 "이벤트가 아직 테이블에
남아 있다"로 바꿔 놓고, 최악의 경우는 **중복**인데 이는 컨슈머가 흡수하도록
만들어져 있습니다.

### publisher confirm 과 mandatory

dispatcher는 채널을 confirm 모드로 두고 메시지 하나씩이 아니라 배치 전체를 기다립니다
— 메시지마다 기다리면 처리량이 왕복 시간의 함수가 되어 버립니다. 또 `mandatory` 로
발행하고 return 을 로그로 남깁니다. 어떤 binding 과도 맞지 않는 라우팅 키는 그렇지
않으면 조용히 버려지기 때문입니다. (exchange 의 `alternate-exchange` 는 같은 것을
서버 쪽에서 잡는 방법입니다.)

### 라우팅은 브로커의 일

프로듀서는 라우팅 키를 고르고 — `order.placed`, `HIGH_VALUE_THRESHOLD` 를 넘으면
`order.placed.high_value` — 컨슈머에 대한 생각을 멈춥니다. `accounting` 은
`order.#` 에 binding 해 전부 보고, `notify` 는 `order.placed.#` 에 binding 해 취소는
결코 보지 않습니다. 둘 다 스스로 아무것도 걸러내지 않는데, 이 부분이 Kafka에는
대응물이 없는 지점입니다. 부분집합만 원하는 컨슈머를 추가하는 일이 코드가 아니라
binding 입니다.

### 재시도 사다리

`accounting` 은 데이터베이스와 이야기하므로 거기서의 실패는 재시도할 만한 경우가
많습니다. 재시도 가능한 실패에서는 복사본을 `accounting.retry.5s` 에, 다음에는
`.30s`, 그다음 `.5m` 에 발행하며 `x-retry-attempt` 헤더를 실어 보냅니다. 각 재시도
큐에는 TTL이 있고 `accounting.redeliver` 로 dead letter 되는데, 이 exchange 는 곧장
`accounting` 으로 되돌려 보냅니다. 마지막 단을 지나면 메시지는 `orders.dead` 로
갑니다.

중요한 세부가 셋 있습니다.

* **지연마다 큐 하나.** TTL이 섞인 큐 하나를 쓰면, 맨 앞 메시지가 자기 지연이 끝날
  때까지 뒤에 있는 것 전부를 붙잡아 둡니다.
* **사다리는 컨슈머마다 따로.** 공용 `orders` exchange 로 dead letter 하면 다른 모든
  컨슈머에게도 다시 전달되므로, 컨슈머마다 자기 direct `*.redeliver` exchange 를
  가집니다.
* **원본을 ack 하기 전에 복사본을 confirm.** 먼저 ack 하면 그 사이에 프로세스가
  죽었을 때 주문을 잃습니다.

`notify` 에는 의도적으로 사다리가 없습니다 — 알림을 두 번 보내는 것이 그 기계장치를
만드는 것보다 싸기 때문입니다 — 그래서 실패를 곧바로 dead letter 큐로 reject 합니다.

### 포기하기

주문이 아닌 본문은 다음 시도에서도 주문이 되지 않으므로, 두 컨슈머 모두 requeue 없이
`basicReject` 합니다. 큐의 `x-dead-letter-exchange` 가 그것을 `orders.dead` 로 보내고,
브로커는 이유를 `x-death` 헤더에 기록합니다.

```sh
docker compose --env-file .env exec rabbitmq \
  rabbitmqctl list_queues name messages
```

### 멱등성

dispatcher는 confirm 을 받은 뒤 트랜잭션 커밋 전에 죽으면 배치를 두 번 발행할 수
있고, 재시도 사다리는 설계상 다시 전달합니다. 그래서 `accounting` 은 자기 항목과
`processed_message` 행을 한 트랜잭션에 쓰고, 이미 본 것은 건너뜁니다. at-least-once
전달 + 중복을 제거하는 컨슈머는 현실의 거의 모든 시스템이 결국 도달하는 형태입니다.

## 흐름 제어

노브가 넷인데, 더 큰 브로커를 찾기 전에 모두 이해해 둘 값이 있습니다. 셋은 큐
argument 이며, 이는 큐를 declare 할 때 고정된다는 뜻입니다. `.env` 에서 하나를 바꾸면
효과를 보기 전에 `make reset-topology` 가 필요합니다.

### Prefetch

`basic.qos` 는 컨슈머 하나가 ack 하지 않은 채로 들고 있을 수 있는 메시지 수를
제한합니다.

큰 prefetch 에 대한 직관적인 이야기 — 컨슈머 하나가 큐 전체를 움켜쥐고 동료들을
굶긴다 — 는 사실이 아닌 것으로 드러났습니다. 브로커는 크레딧이 남은 모든 컨슈머를
라운드 로빈으로 돌기 때문에, 동일한 컨슈머 셋은 prefetch 가 1이든 60이든 60개의 버스트를
20/20/20으로 나눠 갑니다. 양쪽 다 실측했습니다.

큰 prefetch 가 실제로 무엇을 잃게 하는지는 컨슈머들이 *같은 속도가 아닐* 때만
드러납니다. prefetch 된 메시지는 그것을 들고 있는 컨슈머에게 이미 확정된 것이어서,
한가해진 동료에게 넘길 수 없습니다. `make compare-prefetch` 는 주문당 50ms 인 컨슈머
셋과 1000ms 인 컨슈머 하나를 함께 돌립니다.

| prefetch | 60개 주문의 실제 소요 시간 | 느린 컨슈머가 처리한 주문 수 |
| --- | --- | --- |
| 1 | 3s | 1 |
| 60 | 16s | 15 |

같은 일이 다섯 배 오래 걸렸습니다. 버스트의 4분의 1이 가장 처리 못 할 컨슈머에게 미리
확정되었기 때문입니다. 이것이 작은 prefetch 를 쓰는 근거입니다. 누가 바쁜지 아는
시점, 즉 늦게 재분배할 수 있게 해 주는 것이 바로 작은 prefetch 입니다.

### 경쟁 컨슈머와 single active consumer

컨슈머를 확장하는 것은 `deploy.replicas` 뿐입니다 — 큐 하나, 컨슈머 여럿, 브로커가
일을 나눠 줍니다. 넘어설 파티션 수가 없다는 점이 여기서 Kafka와 가장 날카롭게
다릅니다. `CONSUMER_REPLICAS=30` 은 토폴로지를 전혀 바꾸지 않습니다.

대가는 순서입니다. 두 컨슈머가 같은 큐에서 동시에 일하니까요.
`x-single-active-consumer` 가 그것을 되사 줍니다. 모든 레플리카가 subscribe 하고,
하나에게 일이 주어지고, 나머지는 기다립니다. `make consumers` 가 브로커 자신의 관점을
보여 줍니다.

레플리카 셋에 60개 버스트, prefetch 는 같고 argument 만 다를 때.

| | 레플리카 1 | 레플리카 2 | 레플리카 3 |
| --- | --- | --- | --- |
| 경쟁 (accounting) | 20 | 20 | 20 |
| single active (notify) | 60 | 0 | 0 |

활성인 쪽을 멈추면 1~2초 안에 다른 하나가 승격되고 다음 버스트는 전부 그쪽으로
갑니다. 즉 이 argument 아래에서 확장은 처리량이 아니라 failover 를 사는 것입니다.

### 우선순위

`x-max-priority` 는 큐가 들고 있는 것을 재정렬하게 하고, 프로듀서는 고액 주문에
우선순위 5를 줍니다. 쓰기 전에 알아야 할 것이 둘입니다.

이것은 **classic 큐 전용**입니다 — quorum 큐는 `x-max-priority` 를 아예 거부하므로,
우선순위를 켜는 것은 quorum 큐가 존재하는 이유인 복제를 포기하는 값을 치릅니다. 이
프로젝트는 declare 가 실패하게 두는 대신 argument 에서 큐 타입을 유도해 처리합니다.
`NOTIFY_MAX_PRIORITY` 가 0보다 크면 notify 큐는 classic 이 됩니다.

그리고 우선순위는 **아직 큐에 남아 있는 것**만 재정렬합니다. `make compare-priority`
는 평범한 주문 20개를 발행한 뒤 고액 주문 5개를 발행합니다.

| prefetch | 고액 주문이 처리된 순번 |
| --- | --- |
| 1 | 1–13, 곧장 맨 앞으로 |
| 25 | 24–28, 제일 꼴찌 |

prefetch 25에서는 컨슈머가 이미 전부 받아 간 상태였으므로 우선순위가 정렬할 것이 남아
있지 않았습니다. 우선순위와 큰 prefetch 는 양립할 수 없습니다.

### 한도가 있는 큐

무한한 큐는, 멈춘 컨슈머 하나가 어떻게 브로커 전체의 메모리 알람이 되어 모든 퍼블리셔를
막아 세우는지를 보여 주는 경로입니다. `ACCOUNTING_MAX_LENGTH` 는 `x-max-length` 를
`x-overflow=reject-publish` 와 함께 설정해서, 가득 찬 큐가 가장 오래된 메시지를 조용히
버리는 기본 동작(`drop-head`) 대신 발행을 거부하게 합니다.

한도를 10으로 두고 accounting 을 멈추면 파이프라인은 의도대로 동작합니다. dispatcher
의 confirm 이 부정으로 돌아오고, `broker refused …, a bounded queue is full` 을
로그로 남기며, accounting 이 돌아올 때까지 행은 outbox 에 남습니다. 아무것도 잃지
않고, 백로그는 브로커가 아니라 공간이 있는 Postgres 에 쌓입니다.

실제로 돌려 보고서야 드러난 것이 둘입니다.

* **quorum 큐에서 한도는 정확하지 않습니다.** 커밋된 상태를 기준으로 검사하므로, 이미
  비행 중인 발행은 무조건 받아들여집니다. 하나씩 넣으면 10으로 제한된 큐가 11에서
  멈추고, confirm 이 돌아오기 전에 30개를 배치로 발행하면 30개가 다 들어갔습니다.
  2로 제한된 classic 큐는 정확히 2개를 받고 quorum 큐는 3개를 받습니다. quorum 큐의
  `x-max-length` 는 한도 + 비행 중인 것으로 보아야 합니다.
* **거부된 배치는 받아들인 큐들에게 다시 전달됩니다.** 거부하는 큐 하나가 배치 전체를
  nack 하고, dispatcher는 폴링마다 전부를 다시 발행하므로, 같은 라우팅 키의 무한한 큐는
  매번 복사본을 하나 더 모읍니다. 주문 35개를 넣었을 때 `notify` 는 1분 안에 메시지
  120개, accounting 을 재시작한 시점에는 335개를 들고 있었습니다. `accounting` 은 중복을
  제거하니 결과가 맞고, `notify` 는 그렇지 않아서 같은 알림을 수백 번 보냈을 것입니다.
  따라서 큐 하나에 한도를 두는 것은 중복 전달을 이론적인 크래시 구간에서 꾸준한 흐름으로
  바꿔 놓습니다 — 자기 큐에 한도가 있든 없든 컨슈머를 멱등하게 만들어야 하는 실질적인
  근거입니다.

## 클러스터

노드가 하나면 quorum 큐는 부기만 더 많은 큐입니다. 셋이면 이름이 말하는 그것이 됩니다.

```sh
make start-cluster                 # 노드 3개, 같은 쿠키, 같은 conf.d 드롭인
make cluster                       # 리더, 멤버, 알람
./test/verify-node-loss.sh         # 실행 중에 리더를 멈추고 세어 본다
```

노드는 `classic_config` peer discovery 백엔드로 서로를 찾습니다 — 노드 목록이 DNS나
Kubernetes API가 아니라 `src/rabbitmq/cluster.conf` 에 있습니다 — 그리고 같은 Erlang
쿠키를 제시하는 피어에게만 말을 겁니다. 이 드롭인은 클러스터 오버레이에서만
마운트되므로, 단일 노드 실행은 결코 답하지 않을 피어를 기다리며 기동 시간을 쓰지
않습니다.

### 복제는 failover 가 아니다

세 겹으로 복제된 큐라도, 클라이언트가 멈춘 그 노드만 알고 있다면 여전히 닿을 수 없게
됩니다. 해법을 표현하는 방식은 클라이언트마다 다르고, 어느 것도 기본값으로 해 주지
않습니다.

| | 목록을 받는 방법 |
| --- | --- |
| Go (`amqp091-go`) | 내장된 것이 없음 — `Broker.dialAny` 가 항목을 차례로 시도 |
| Java (`amqp-client`) | `newConnection(List<Address>)`, 모든 복구 시도에서 사용됨 |
| .NET (`RabbitMQ.Client`) | `CreateConnectionAsync(IList<AmqpTcpEndpoint>)` |

그래서 `RABBITMQ_URL` 은 세 언어 모두에서 쉼표로 구분된 목록을 받습니다. 단일 노드
설정과 클러스터 설정의 유일한 차이입니다.

### 리더는 시키지 않으면 한곳에 몰린다

quorum 큐의 리더는 기본적으로 declare 하는 클라이언트가 접속한 노드가 됩니다. 이
토폴로지 전체를 프로듀서 하나가 declare 하므로, 리더 일곱 개가 모두 노드 1에
놓였습니다. 모든 쓰기가 한 프로세스를 지나가고 나머지 둘은 복제만 했습니다. declare
시점의 `x-queue-leader-locator: balanced` 가 이를 흩어 놓고, 여기서는 3/2/2 가 됩니다.

### 노드 하나를 잃으면 실제로 무엇을 잃는가

`./test/verify-node-loss.sh` 는 팔로워가 아니라 큐를 **리드하는** 노드를 주문 100개
중간에 멈춥니다.

| | 결과 |
| --- | --- |
| 넣은 주문 | 100 of 100 |
| 발행되지 못한 것 | 0 |
| accounting 항목 | 100 of 100 |
| 중복 | 0 |
| 이후 리더 | 살아남은 두 노드에 재선출 |

이에 대해 할 일은 아무것도 없었습니다. 브로커를 멈추면 프로듀서가 재접속을 배우기
전까지 멈춰 있던 단일 노드 무손실 테스트와 비교해 보세요.

**두 번째** 노드를 멈추는 지점부터 흥미로워집니다. 셋 중 둘이 내려가면 quorum 이 없고,
그 실패 양상은 nack 을 기대하는 머릿속 모형과 다릅니다.

```text
level=ERROR msg="outbox dispatch failed, will retry"
  error="waiting for confirm of dfb5b4b2…: context deadline exceeded"
```

발행은 confirm 도, 거부도 되지 않습니다. 큐가 커밋할 수 없으니 브로커는 아무 말도 하지
않고, 타임아웃 없이 confirm 을 기다리는 dispatcher 는 영원히 기다릴 것입니다.
`OUTBOX_CONFIRM_TIMEOUT` 이 그것을 재시도로 바꾸는 장치입니다. API는 그동안에도 계속
`202` 를 반환했고, 이벤트는 outbox 에 남았으며, 두 번째 노드가 돌아온 뒤 10초쯤 지나
백로그는 스스로 빠졌습니다.

### 그리고 Go 퍼블리셔, 노출 지점이 다르다

퍼블리셔는 아무것도 ack 하지 않으므로 낡은 delivery tag 문제는 닿을 수 없습니다. 그
대응물은 **publisher confirm** 이고, 그 태그 역시 채널마다 따로이며 1에서 다시
시작합니다 — 그래서 질문은 채널이 죽는 순간 미결인 confirm 들이 어떻게 되는가입니다.

클라이언트는 `deferredConfirmations.Close()` 에서 그에 답합니다. 미결 confirm 은 전부
`setAck(false)` 로 해소됩니다. 매달린 채 남지 않고 — 중요한 부분은 — 결코 긍정으로
해소되지 않습니다. dispatcher는 부정 confirm 에서 `MarkPublished` *이전에*
반환하므로 트랜잭션은 커밋되지 않고 행은 outbox 에 남아 다시 발행됩니다. 중복은
가능하고, 유실은 불가능합니다.

퍼블리셔 자신의 노드를 겨냥한 노드 kill 로 두 번 측정했습니다.

| | 결과 |
| --- | --- |
| 버스트 중간에 kill | 주문 97개 수락, 97개 저장, 발행 안 된 것 없음 |
| 지속 부하 중 kill | 장애 구간 동안 주문 11,520개 투입, 수렴 후 발행 안 된 것 0, **accounting 항목이 없는 주문 0** |

이 점검이 찾아낸 것은 유실이 아니라 거짓말이었습니다. 부정 confirm 분기가
`broker refused …, a bounded queue is full` 이라고 보고했는데, 이는 적어도 두 원인 중
하나입니다. `reject-publish` 와 함께 `x-max-length` 에 도달한 큐가 발행을 거부하는
경우, 그리고 발행이 비행 중인 채로 채널이 닫히는 경우가 똑같은 부정 confirm 을
만듭니다. 장애를 디버깅하는 사람은 가득 찬 큐를 찾아 나섰을 것입니다. 이제 메시지는 둘
다 이름을 댑니다.

무엇이 *검증되지 않았는지*도 정확히 말할 값이 있습니다. 실제로 노드가 죽으면 보통 한
단계 앞에서, 즉 발행 호출 자체가 실패하는 형태로(`the channel closed, reconnecting`)
드러납니다. 발행은 성공했는데 그 confirm 이 고아가 되는 구간은 좁기 때문입니다. 부하를
걸고 반복해서 kill 해도 그 구간에 들어가지 않았습니다. 고친 메시지는 그 구간을 잡아
본 것이 아니라 클라이언트 소스에 근거합니다.

## 알람, 또는 백프레셔가 세상을 멈추는 이유

RabbitMQ는 더 많은 일을 받지 않는 방식으로 자신을 보호하고, 그것을 큐 단위가 아니라
브로커 전체로 합니다. `make alarm-on` 은 메모리 워터마크를 0으로 떨어뜨려 이를 강제로
일으킵니다.

| | 메모리 알람 아래에서 |
| --- | --- |
| 퍼블리셔 | 차단됨 — 클러스터의 모든 노드, 모든 연결 |
| 컨슈머 | 영향 없음. 알람이 올라간 동안 두 큐가 60에서 0까지 빠졌다 |
| `list_connections state` | 발행하는 연결은 `blocking`, 이미 멈춘 연결은 `blocked` |
| 클라이언트가 보는 것 | 도착하지 않는 confirm — quorum 이 없을 때와 같은 증상 |

마지막 행이 함정입니다. 차단된 퍼블리셔는 에러를 받지 않으므로, `connection.blocked`
를 듣지 않는다면 클라이언트 입장에서 메모리 알람과 깨진 quorum 은 구별할 수 없습니다.
그래서 프로듀서는 이제 이렇게 듣습니다.

```text
level=WARN msg="the broker blocked this connection, publishes will not be
  confirmed until it clears" reason="low on memory"
```

한 노드에서 올라간 알람이 세 노드의 퍼블리셔를 모두 막습니다. 이 부분은 Kafka에
대응물이 없습니다. 거기서는 압박을 받는 브로커가 자기가 가진 파티션에 대해 느려지거나
거부하고, 프로듀서는 레코드마다 에러를 봅니다. 여기서는 클러스터 전체가 무엇이든 받기를
멈추고, 유일한 단서는 대부분의 클라이언트가 무시하는 통지입니다.

## 포기한 것을 다시 흘려보내기

dead letter 는 전략의 절반일 뿐입니다. 실패한 이유가 고쳐졌을 때 누군가는 메시지를
되돌려 놓아야 합니다. Kafka는 오프셋을 되감고, RabbitMQ는 메시지를 옮겨야 하며, 그
도구가 **shovel** 입니다. 큐를 읽어 다른 곳에 발행하면서 ack 하는, 브로커 쪽
컨슈머입니다.

```sh
make replay-dead                                  # accounting 큐로
DEST_QUEUE=notify make replay-dead                # 대신 notify 로
ROUTING_KEY=order.placed make replay-dead         # orders exchange 를 통해서
```

`src-delete-after: queue-length` 는 shovel 이 시작 시점에 큐에 있던 것을 다 빼내면
멈추게 합니다. 끝난 뒤 파라미터를 지우는 것도 중요합니다. 종료된 shovel 은 여전히
*정의되어* 있고, 브로커를 재시작하면 다시 돌 것입니다.

### 전부 조용히 잃어버린 재생

이것의 뻔한 버전 — `orders.dead` 를 `orders` exchange 로 되돌려 shovel 하기 — 은
메시지 6개를 지우고 하나도 전달하지 않았습니다. 큐는 6에서 0이 되었고, 어떤 컨슈머도
아무것도 보지 못했고, 어디에도 아무것도 나타나지 않았습니다.

dead letter 처리가 라우팅 키를 `dead.accounting` 으로 바꿔 놓았고, `orders` exchange
는 `order.#` 와 `order.placed.#` 에 binding 되어 있습니다. 어느 쪽도 맞지 않으니 재생된
메시지는 모두 라우팅 불가였습니다. dispatcher라면 `mandatory` 가 그것을 잡아 주었겠지만,
**shovel 에는 mandatory 플래그가 없어서** 메시지는 흔적도 없이 버려졌습니다.

여기서 두 가지 변경이 나왔습니다.

* `orders` 와 `orders.dead` exchange 는 이제
  `alternate-exchange: orders.unroutable` 을 답니다. `mandatory` 의 서버 쪽 버전으로,
  자발적으로 켠 퍼블리셔가 아니라 모든 퍼블리셔에 적용됩니다. 같은 재생을 다시 돌리자
  두 메시지가 아무 데도 아닌 곳이 아니라 `orders.unroutable` 에 들어왔습니다.
* 재생의 기본 목적지는 exchange 가 아니라 **큐** 입니다. shovel 하나는 라우팅 키를
  하나만 설정할 수 있고, 섞인 큐에 하나를 강제하면 고액 주문을 조용히 평범한 주문으로
  바꿔 버릴 것이기 때문입니다.

동작해야 할 재생은 동작합니다. `orders.dead` 에 유효한 주문을 심고 `make replay-dead`
를 돌리면 `accounting` 을 지나 Postgres 까지 들어갔습니다 —
`recorded order 6475b2b1… on attempt 0`.

## 장애 아래에서 대조하기

이 점검의 Kafka 버전은 프로듀서가 ack 받은 레코드와 컨슈머가 다시 읽은 레코드를
비교합니다. 거기서는 로그가 *곧* 원장이기 때문입니다. 여기에는 그 역할을 하는 것이
없으므로 원장을 조립해야 합니다. Postgres 는 무엇이 수락되고 무엇이 발행되었으며
무엇이 저장되었는지 알고, 브로커는 무엇이 여전히 큐에 있고 죽었으며 라우팅 불가인지
압니다. 시나리오는 그것들이 일치할 때만 통과합니다.

```sh
make reliability                                  # 해당되는 모든 시나리오
./test/reliability/run.sh --scenario quorum-loss --dwell 60
./test/reliability/run.sh --list
```

각 시나리오는 주문 N개를 넣고, 3분의 1 지점에서 장애를 주입하고, 그것을 유지하고,
복구하고, 수렴을 기다린 다음 다섯 가지를 확인합니다.

* API가 수락한 모든 주문이 `orders` 테이블에 있는가 — `202` 는 주문과 그 outbox 행을
  쓰는 트랜잭션이 커밋된 뒤에만 보내집니다.
* outbox 가 0까지 빠져서 아무것도 발이 묶이지 않았는가.
* 처리될 수 있었던 모든 주문이 정확히 한 번 저장되었는가.
* `orders.unroutable` 에 아무것도 남지 않았는가.
* poison 주문이 두 컨슈머 모두에게서 두 번 dead letter 되었고, 어느 쪽도 잃지 않았는가.

통과 자체보다 값이 나가는 설계 지점이 둘 있습니다.

**장애는 유지되어야 합니다.** 주문 60개를 넣는 데 1초 정도이므로, 3분의 1 지점에서
주입하고 끝에서 복구하는 장애는 아무것과도 겹치지 않습니다. `--dwell` 이 그것을
자리에 붙들어 두고, outbox 는 끝에서가 아니라 내내 표본을 뜹니다. 장애가 끝난 뒤의
깊이는 그것이 얼마나 심하게 물었든 0이기 때문입니다.

**물지 않은 장애는 통과가 아니라 실패한 테스트입니다.** `alarm` 과 `quorum-loss` 는
발행을 최소 하나는 발이 묶이게 해야 하고, 그러지 못하면 하네스가 실패시킵니다. 그렇지
않으면 그 실행은 장애가 중요해지기 전에 복구되었다는 것만 증명합니다.

### 복제 부족은 모든 메시지 수를 통과한다

제 값을 한 점검은 메시지에 관한 것이 전혀 아닙니다. quorum 큐의 멤버십은 큐를
declare 할 때 고정되므로, 클러스터가 형성을 마치기 전에 declare 된 토폴로지는
**멤버가 하나씩인** 큐를 얻습니다 — 평범한 quorum 큐처럼 보이고, 아무것도 복제하지
않으며, 대조는 완벽하게 통과하는 큐입니다. 그래서 하네스는 실행 중인 노드 수보다 멤버가
적은 큐가 하나라도 있으면 아예 실행을 거부하고, `make grow-queues` 가 그 수리입니다.

가정이 아니었습니다. `make start-cluster` 가 정확히 그것을, 그보다 더한 것을 만들어
냈습니다.

```text
rabbitmq  sees: rabbit@rabbitmq
rabbitmq2 sees: rabbit@rabbitmq2, rabbit@rabbitmq3
rabbitmq3 sees: rabbit@rabbitmq2, rabbit@rabbitmq3
```

클러스터 둘, 건강한 컨테이너 셋, 어디에서도 불평 없음. 노드는 *그 순간* 닿는 피어에서
seed 를 고르고, 하나를 찾는 기본 예산은 0.5초 간격 열 번입니다. 노드 2는 노드 3은 볼 수
있었지만 노드 1은 볼 수 없었으므로 스스로를 선출했습니다. 설정 셋이 이를 고칩니다 —
`target_cluster_size_hint = 3` 은 노드가 먼저 답한 쪽과 진행하는 대신 나머지를
기다리게 하고(또한 새 quorum 큐가 몇 멤버로 시작할지도 결정합니다), 여기에 discovery
재시도 예산을 5초가 아니라 1분으로 둡니다. 그 뒤 연속 세 번의 콜드 스타트: 노드 3개,
큐 7개, 각각 멤버 3개.

프로듀서도 declare 전에 세 노드가 모두 건강해지기를 기다립니다. 노드 하나가 이미 내려간
상태의 콜드 스타트를 희생하는 값이 있고, 그럴 값이 있습니다. `depends_on` 은 `up` 에서만
평가되므로, 실행 중에 잃은 노드는 여전히 아무 일도 아닙니다.

### 전달 수를 세는 두 방법, 둘 다 틀렸다

`notify` 는 자기 기록을 남기지 않으므로 일을 했다는 증거는 전달 수뿐인데, 그것을 얻으려는
두 시도가 서로 무관한 이유로 실패했습니다.

로그를 grep 하는 것은 괜찮아 보였고 괜찮지 않았습니다. json-file 드라이버는 5MB 에서
로테이트하므로, *이후 총계 빼기 이전 총계* 로 잡은 델타는 앞선 줄들이 사라진 뒤에는 바쁜
실행을 조용히 과소 보고합니다. 어떤 시나리오는 전부 처리된 것이 명백한 주문 60개에 대해
전달 20건이라고 보고했습니다.

브로커 자신의 큐별 카운터가 그것을 대체했고 다른 방식으로 실패했습니다. 카운터는 큐를
호스팅하는 노드에 있으므로 재시작이나 리더 이동이 초기화하고, 하네스는 먼저 답한 노드를
읽으므로 before 와 after 가 다른 노드에서 올 수 있습니다. 그러면 델타는 어디로든
떨어집니다. 음수이거나, 양수지만 과소 보고(60건을 처리한 실행에 9). 음수만 막는 것으로는
부족했습니다. 과소 보고되는 경우는 양수이기 때문입니다.

그래서 전달 수는 이제 어디서나 *보고되고*, 장애를 주입하지 않는 시나리오에서만
*검사됩니다*. 장애 아래에서 그것을 대신하는 것은 수렴입니다. notify 큐가 0에 도달하는
것, 컨슈머가 모든 메시지를 ack 하지 않으면 도달할 수 없는 상태입니다. 교훈은
RabbitMQ에 관한 것이 아닙니다 — 테스트하려는 바로 그 장애에서 초기화되는 카운터는 측정의
근거가 아니고, Postgres 의 durable 한 원장이 근거라는 것입니다.

### 자동 복구, 그리고 .NET 컨슈머가 그것을 쓰지 않는 이유

시나리오를 연달아 돌리자 `notify` 가 완전히 멈춰 섰고, 원인은 바로 그것을 막으려고 있는
복구 기능이었습니다.

먼저 증상입니다. 클러스터 장애 이후 레플리카 셋은 각각 prefetch 창을 가득 채운 채
앉아 있었고 — 셋을 합쳐 ack 되지 않은 60건, 그 뒤에 더 많은 것이 큐에 — 그러는 동안
브로커는 컨슈머 셋 다 **활성**, 연결 셋 다 `running`, 어디에도 알람 없음으로
보고했습니다. 멈춘 메시지는 평범했습니다. 들여다보니 유효한 `order.placed` 였습니다.
세 로그 어디에도 에러 한 줄 없고, 12초 동안 깊이가 움직이지 않았고, 레플리카를 재시작한
순간 큐가 빠졌습니다. 즉 메시지와 브로커는 괜찮고 컨슈머 프로세스가 괜찮지 않았습니다 —
Java 컨슈머와 Go 퍼블리셔는 같은 장애에서 스스로 복구했는데 말입니다.

클라이언트 자신의 연결 이벤트를 계측하자 사슬의 이름이 드러났습니다.

```text
warn: The connection closed: 320 CONNECTION_FORCED - broker forced connection closure
fail: Delivery 11 threw ...: AlreadyClosedException: Already closed ...
        at RabbitMQ.Client.Impl.RecoveryAwareChannel.BasicAckAsync
info: The connection recovered
```

연결이 죽는 순간 비행 중이던 전달은 더 이상 존재하지 않는 채널에 속한 delivery tag 를
지니고 있습니다. 그것을 ack 하면 위처럼 `AlreadyClosedException` 을 던지거나, 복구가
완료된 뒤라면 복구 이전의 태그로 간주되어 **조용히 폐기**됩니다. 측정된 결과는 이렇습니다.
컨슈머는 복구 후에도 메시지를 계속 처리했고, 19건을 처리했고, 그 ack 들은 하나도 효력이
없었고, 브로커는 전달 20건을 미결로 계속 붙들었고, 컨슈머에게는 ack 되지 않은 메시지가
`prefetch` 를 넘게 보내지지 않으므로 전달은 완전히 멈췄습니다.

첫 짐작은 async 핸들러에서 예외가 빠져나가 클라이언트의 dispatcher 를 죽였다는
것이었습니다. 그것은 틀렸고, 계측이 그것을 보여 줬습니다. 그 예외들은 *잡혀서* 로그에
남았고, 컨슈머는 그래도 멈췄습니다.

고침은 자동 복구에 기대는 것을 멈추고 재접속을 직접 소유하는 것입니다. 각 연결이 자기
채널과 자기 컨슈머를 가진 하나의 **세대(generation)** 가 됩니다.

* 전달은 세대를 넘을 수 없습니다 — 비행 중인 것은 자기 채널과 함께 죽고, 브로커가 그것을
  requeue 하고, 다음 세대가 그것을 ack 할 채널에 속한 태그와 함께 다시 받습니다.
* 채널은 캡처되지 않고 핸들러에 인자로 전달되므로, ack 가 나중 세대의 채널에 닿는 일은
  결코 없습니다.
* 이미 닫힌 채널에서 정산(settle)하는 것은 시도하지 않고 건너뛰며 로그를 남깁니다.
  브로커가 그 메시지를 이미 requeue 했기 때문입니다.

같은 근본 이유로, 이 프로젝트의 Go 퍼블리셔가 이미 하고 있는 방식입니다.

### Java 클라이언트의 같은 규칙, 그리고 그것이 살아남는 이유

당연한 다음 질문은 `accounting` 에 같은 문제가 있는지이고, 답은 같은 *규칙* 을 갖지만
같은 결과는 아니라는 것입니다.

Java 클라이언트를 디컴파일하면 `RecoveryAwareChannelN.basicAck` 이 .NET 쪽과 똑같이
하는 것을 볼 수 있습니다. `deliveryTag - activeDeliveryTagOffset` 을 계산하고 결과가
양수가 아니면 **조용히 반환** 하므로, 복구 이전 태그에 대한 ack 는 에러 없이 버려집니다.
같은 클래스가 또 하는 일, 그리고 차이를 만드는 것은 `processDelivery` →
`offsetDeliveryTag` 입니다. 애플리케이션이 보기 전에 *들어오는* 모든 delivery tag 를 그
같은 offset 만큼 올려 줍니다. 그래서 복구 이후의 전달은 offset 위에 떨어져 정상적으로
ack 되고, 진짜로 낡은 태그만 폐기됩니다. .NET 클라이언트는 버리는 쪽은 공유하고, 측정해
보면 보정하는 쪽은 공유하지 않습니다.

같은 방식으로, `accounting` 이 실제로 접속해 있던 노드를 겨냥해 측정했습니다 — 첫 시도는
*다른* 두 노드를 멈춘 것이어서 클라이언트가 연결을 잃지조차 않았고, 아무것도 증명하지
못했습니다.

```text
connection lost: CONNECTION_FORCED - broker forced connection closure
recovering the connection
connection recovered; anything in flight will be redelivered
skipping abedcb49-… for order 4c9aab1f-…, already recorded
skipping 49db08d0-… for order 1a708d9d-…, already recorded
```

장애 순간 ack 되지 않은 전달이 20건, 그 뒤 큐는 0까지 빠지고 주문 35개가 더
기록되었습니다. 멈춤 없음.

거기서 가져갈 것이 셋입니다.

* **여기서 맞다는 것이 일반적으로 맞다는 뜻은 아닙니다.** 비행 중이던 전달은 브로커가
  requeue 해서 두 번째로 처리되었습니다 — 가능한 정도가 아니라 보장된 일입니다.
  `accounting` 이 그에 대해 옳은 것은 오직 `processed_message` 가 두 번 처리하는 것을
  무연산으로 만들기 때문입니다. 그것이 없는 Java 컨슈머는 복구마다 이중 계산을 할 것입니다.
* **Java 는 적어도 불평은 합니다.** 이미 닫힌 채널에서 ack 하면 거기서는
  `AlreadyClosedException` 을 던지고, 클라이언트가 그것을 예외 핸들러로 보내 로그를
  남깁니다. .NET 쪽은 조용했고, 그래서 찾는 데 계측이 필요했습니다.
* **전달 콜백을 블로킹하면 복구가 늦어집니다.** 메시지당 2초를 재우자 클라이언트가
  `Consumer dispatcher for channel didn't shutdown after waiting for 10000 ms` 를
  남겼습니다 — dispatcher 를 10초 기다리고 포기합니다. `PROCESSING_DELAY_MS` 가 기본값
  0이면 무해하고, 콜백 안에서 진짜 일을 하지 말아야 할 이유입니다.

두 컨슈머는 이제 연결 상실과 복구를 로그로 남기는데, 이는 둘 다 갖지 못했던
부분입니다. .NET 쪽은 증명이 필요했기 때문이고, Java 쪽은 "복구된다"가 가정하기보다
확인할 수 있어야 하는 주장이기 때문입니다.

멈춤을 일으켰던 그 장애를 다시 돌려 검증했습니다 — 레플리카가 ack 되지 않은 메시지 20건을
들고 있는 동안 셋 중 둘을 멈춤. 이전에는 20 미결로 무한히 얼어 있었습니다. 이후에는
노드가 돌아오면서 `51 → 36 → 21 → 6 → 0`, requeue 된 전달은 건너뛴 것으로 로그에
남고, 주문 180개가 accounting 항목 180개와 대조되며 발행 안 된 것은 없었습니다.

## 두 알람, 그리고 그들이 공유하는 것

6장에서는 메모리 알람을 일으켰습니다. 나머지 하나도 같은 방식으로 동작하는데, 바로 그것이
지루하기 때문에 정확히 알아 둘 값이 있습니다.

```sh
make disk-alarm-on      # LIMIT=100GB, 즉 디스크에 있는 것보다 많은 여유 공간
make disk-alarm-off
```

필요한 여유 공간을 디스크가 실제로 가진 것보다 크게 잡으면, 아무것도 채우지 않고 알람이
즉시 올라갑니다. 그 뒤에 벌어지는 일은 관찰 가능한 모든 면에서 메모리 알람과 동일합니다.
퍼블리셔는 클러스터 전역으로 차단되고, 컨슈머는 영향이 없고 — 알람이 올라간 채로 메시지
20건이 0까지 빠졌습니다 — 프로듀서가 이제 듣는 통지 말고는 클라이언트에게 오는 것이 똑같이
없습니다. 다른 것은 이유뿐입니다.

```text
level=WARN msg="the broker blocked this connection, publishes will not be
  confirmed until it clears" reason="low on disk"
```

그 한 단어가 둘 사이의 차이 전부이며, 브로커가 무엇이 부족한지로 원인을 추론하는 대신
`connection.blocked` 를 로그로 남겨야 하는 근거입니다.

## 트레이싱, 그리고 outbox 가 그것에 하는 일

```sh
make start-traced                       # Jaeger 추가; http://localhost:16686 열기
make place-retrying && make trace ARGS=--longest
```

Jaeger 는 OTLP 를 직접 받으므로 컬렉터가 없습니다. 프로덕션에서는 샘플링, 배칭, 마스킹이
있어야 할 자리가 컬렉터지만, 여기서는 아무것도 보여 주지 않는 홉이 될 것입니다. 세
서비스가 서로 다른 방식으로 거기 도달한다는 점이 흥미로운 부분입니다 — Java 에이전트는
묻지 않고도 자기 RabbitMQ 클라이언트를 계측하고, Go 와 .NET 쪽은 손으로 합니다.

**outbox 는 흔한 가정을 깨뜨립니다.** 보통은 발행이 그것을 일으킨 요청 안에서
일어나므로 trace 컨텍스트가 그냥 스코프에 있습니다. 여기서는 dispatcher 가 발행할 때쯤
요청은 이미 오래전에 반환되었으므로 컨텍스트를 메모리에 들고 있을 수 없습니다. 이벤트와
함께 outbox 행에 써 두고 발행 시점에 다시 읽습니다. 그것이 없으면 주문마다 트레이스가
둘이 됩니다 — HTTP 요청 하나, 브로커에서 시작하는 것 하나.

`make place-retrying` 한 번을 `make trace ARGS=--longest` 로 출력한 것입니다.

```text
trace 732637b22c5a0560  18 spans
  producer     POST /orders                       +       0ms      3.4ms
    producer     publish order.placed             +     113ms      0.0ms
      notify     consume order.placed             +     193ms      0.5ms
      accounting accounting process               +     694ms     17.4ms
        accounting <default> publish              +     705ms      3.8ms
          accounting accounting process           +    5716ms      7.1ms
            accounting <default> publish          +    5718ms      0.6ms
              accounting accounting process       +   35725ms      5.5ms
                accounting INSERT accounting_entry +  35727ms      0.5ms
                accounting basic.ack              +   35729ms      0.2ms
```

어떤 로그로도 분명해지지 않는 것 넷을 여기서 읽을 수 있습니다.

* **재시도 사다리는 그 틈입니다.** `+5716ms` 와 `+35725ms` 가 5초와 30초 TTL 이며,
  파일 안에서 한 시간 떨어져 있는 로그 두 줄이 아니라 아무 일도 일어나지 않은 시간으로
  보입니다.
* **outbox 의 지연에 숫자가 붙습니다.** 주문을 수락하고 발행하기까지 113ms 가 dispatcher
  의 폴링 간격이며, 요청 경로에서 결코 발행하지 않는 대가입니다.
* **각 `basic.ack` 앞의 `Channel.waitForConfirmsOrDie`** 가 "원본을 ack 하기 전에
  복사본을 confirm 한다"는 규칙이고, 이 문서의 주장이 아니라 하나의 span 으로 나타납니다.
* **포기는 다르게 보입니다.** poison 주문의 트레이스는 사다리 없이 `basic.reject` 로
  끝나는 5개 span 입니다.

설정 함정이 둘, 둘 다 조용합니다.

* .NET 익스포터의 기본값은 **gRPC** 입니다. OTLP/HTTP 엔드포인트를 가리키면 아무것도
  내보내지 않고 아무 말도 하지 않으므로, `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` 는
  선택이 아닙니다. 증상은 트레이스에서 서비스가 그냥 없는 것입니다.
* Go SDK 에서 설정하지 않은 propagator 의 기본값은 **none** 이고, 그러면 컨텍스트는
  어디에도 주입되지 않습니다. 그래도 전부 동작하고, 모든 서비스가 span 을 보고하고, 모든
  컨슈머가 자기 트레이스를 시작합니다.

## 파티션, 아무것도 멈추지 않는 경우

노드를 멈추는 것은 모두가 동의하는 일입니다. 나머지가 그것이 가는 것을 보고 계속합니다.
파티션은 모든 노드가 실행 중이고, 모든 노드가 자기는 괜찮다고 믿고, 각 쪽이 자기만 볼 수
있는 경우입니다 — 그래서 양쪽 다 자기가 클러스터라고 결정할 수 있습니다.
`cluster_partition_handling = autoheal` 은 클러스터를 만든 때부터 설정되어 있었고 한
번도 검증된 적이 없었습니다.

```sh
make partition          # 노드 1을 한쪽에, 노드 2와 3을 다른 쪽에
make partition-status
make heal
./test/reliability/run.sh --scenario partition --dwell 75
```

분할은 각 컨테이너의 네트워크 네임스페이스 안에서 `iptables` 로 만들며, 클러스터링
포트(25672)와 epmd(4369)만 막습니다. AMQP 는 일부러 건드리지 않습니다. 클라이언트는
여전히 모든 노드에 닿을 수 있고, 그것이 이것을 장애가 아니라 파티션으로 만듭니다.

### 각 쪽이 무엇을 볼 수 있었고, 무엇을 할 수 있었나

| | 소수 쪽 (노드 1) | 다수 쪽 (노드 2, 3) |
| --- | --- | --- |
| `cluster_status` | 자기 자신만 | 서로만 |
| `Network Partitions` | **(none)** | **(none)** |
| 클라이언트 연결 | 0 | 컨슈머 여섯 전부, 그리고 프로듀서 |
| `list_queues` | 아무것도 반환하지 않음 | 정상 |
| 메시지 발행 | **멈춤, 30초에 kill** | `{"routed":true}` |

여기서 통과보다 값이 나가는 것이 셋입니다.

* **한쪽만 보고 파티션과 장애를 구별할 수는 없습니다.** 각 쪽은 나머지를 그냥 실행 중이
  아니라고 보고하고, `Network Partitions` 는 양쪽 다 `(none)` 이라고 합니다 — 파티션은
  양쪽이 다시 만난 뒤에야 *기록* 됩니다. 감지도 즉시가 아닙니다. Erlang tick 타임아웃
  때문에 끊긴 링크는 최대 1분까지 눈에 띄지 않고, 이 테스트의 첫 시도는 아직 눈치채지
  못한 것일 뿐인데 실패한 것처럼 보였습니다.
* **소수 쪽은 거부하지 않고 멈춥니다.** 격리된 노드를 통한 발행은 30초에 kill 될 때까지
  여전히 기다리고 있었고, 다수 쪽을 통한 동일한 발행은 즉시 반환했습니다. quorum 을 잃은
  경우, 메모리 알람과 같은 신호이고, 이 프로젝트에서 "실패는 침묵이다"의 세 번째
  사례입니다.
* **클라이언트는 스스로 정리했습니다.** 모든 컨슈머와 프로듀서가 개입 없이 다수 쪽으로
  옮겨 갔습니다. 각자가 전체 노드 목록을 받았기 때문입니다. 파이프라인은 스플릿 브레인을
  지나 계속 동작했고, 그 설정 하나의 보상입니다.

### autoheal 이 실제로 하는 일

링크를 고치는 순간이 그것이 움직이는 지점이고, 로그는 그에 대해 노골적입니다.

```text
* Winner:     rabbit@rabbitmq2
* Losers:     [rabbit@rabbitmq,rabbit@rabbitmq3]
Autoheal: we were selected to restart; winner is rabbit@rabbitmq2
Mnesia(rabbit@rabbitmq): ** ERROR ** mnesia_event got {inconsistent_database,
                                     starting_partitioned_network, ...}
```

losers 를 보세요. `rabbit@rabbitmq3` 은 **다수** 쪽에 있었는데도 재시작되었습니다.
autoheal 은 승리하는 *노드* 하나를 고르고 클러스터의 다른 모든 노드를 재시작합니다.
소수 쪽이 아닙니다. 파티션을 살아남은 것이 그 노드를 복구로부터 보호해 주지는 않습니다.
실제 트래픽을 받는 클러스터에서 이것은 파티션보다 훨씬 큰 사건이며, 대신
`pause_minority` 를 쓸 근거입니다 — 양쪽을 다 돌게 두고 나중에 정리하는 대신 소수 쪽을
즉시 멈춥니다.

장애를 75초 유지한 채로 전 과정을 대조했습니다. 주문 60개 수락, 60개 기록, 60개 저장,
끝에 발이 묶인 것 없고 라우팅 불가도 없음. 정점에서 54개가 outbox 에서 기다렸으니 장애는
확실히 물었습니다. 수렴에 115초가 걸렸고, 대부분은 autoheal 이 재시작한 노드들이 돌아오는
시간이었습니다.

## 스트림, 두 번 읽을 수 있는 것

모든 주문은 두 큐뿐 아니라 `orders.stream` 으로도 라우팅됩니다. 발행 쪽은 전혀 바뀌지
않습니다 — 프로듀서는 스트림의 존재를 모릅니다 — 다만 같은 레코드가 소비되는 대신
보존됩니다.

```sh
make stream                     # 몇 개의 레코드를 담고 있는가
make replay FROM=first COUNT=10
make replay FROM=last
make replay FROM=42
make replay FROM=10m            # 또는 RFC3339 타임스탬프
make compare-stream             # 전체 대비를 끝에서 끝까지
```

`make compare-stream` 은 주문을 넣고, `accounting` 이 자기 큐를 비우기를 기다린 다음,
양쪽을 보여 줍니다.

```text
accounting queue 0    <- consuming emptied it
orders.stream    20   <- consuming did not touch it
```

큐는 단지 빈 것이 아니라 *읽을 수 없습니다*. 어떤 값을 치르더라도 돌아갈 오프셋이
없습니다. 스트림은 같은 스무 개 레코드를 묻는 누구에게나, 그가 묻는 어느 지점에서든,
묻는 만큼 여러 번 건네줍니다 — `first` 를 읽고, 다음에 오프셋 `2`, 그다음 `1m` 전,
그리고 다시 `first`, 전부 마땅한 것을 반환하고 어느 것도 서로를 방해하지 않았습니다.

### 스트림이 아닌 것

모델 전체가 큐인 브로커에 로그를 붙인 것이고, 이어붙인 자리가 보입니다.

* **보존 정책만이 레코드가 떠나는 유일한 길입니다.** 소비는 아무것도 제거하지 않으므로,
  `x-max-age` 나 `x-max-length-bytes` 가 없는 스트림은 디스크가 버티지 못할 때까지
  자랍니다. 두 한도 모두 *가장 오래된* 쪽을 잘라내며, 단위는 세그먼트입니다. 세그먼트
  하나가 온전히 한도 밖으로 나가기 전에는 아무것도 버려지지 않습니다.
* **`first` 는 아직 보존된 가장 오래된 것이지, 맨 처음이 아닙니다.** 스트림을 30 KB로
  제한하고 주문 360개를 발행하자 117개를 들고 있었고, `-from first` 는 오프셋
  **252** 에서 시작했습니다. 오프셋 0부터 251까지는 사라졌습니다.
* **잘려 나간 오프셋은 에러가 아닙니다.** 오프셋 `5` 를 요청하거나, 그만큼 오래된 것이
  남아 있지 않은데 `2h` 전을 요청하면, 조용히 보존된 가장 오래된 레코드에서 시작합니다.
  보존 창 밖으로 밀려난 컨슈머는 그래서 구멍을 안고 재개하며 그 사실을 결코 듣지 못합니다
  — Kafka 의 `auto.offset.reset` 과 같은 위험인데, 그것을 소리 나게 만들 설정이 없습니다.
* **컨슈머는 prefetch 를 설정해야 하고**, 이것은 적어도 소리를 냅니다.
  `PRECONDITION_FAILED - consumer prefetch count is not set for stream queue`.
  큐는 전달이 그것을 제거하므로 얼마를 건네줄지 짐작할 수 있지만, 스트림은 아무것도
  제거되지 않으므로 짐작할 수 없습니다.
* **ack 는 부기가 아니라 흐름 제어입니다.** 크레딧 창을 움직이고 아무것도 기억하지
  않으므로, 멈춘 곳에서 재개하려는 AMQP 0.9.1 컨슈머는 오프셋을 스스로 저장해야 합니다.
  서버 쪽 오프셋 추적은 포트 5552의 전용 스트림 프로토콜의 기능이며, 여기서 쓰는 AMQP
  인터페이스의 기능이 아닙니다.
* **큐의 기계장치는 하나도 적용되지 않습니다.** dead letter 도, 메시지 단위 reject 도,
  재시도 사다리도, 우선순위도 없습니다. 스트림은 읽는 곳이지 실패해 들어갈 곳이 아닙니다.

그래서 outbox 는 있던 그대로 남습니다. 스트림은 일어난 일의 재생 가능한 *복사본* 이고,
그것은 이벤트가 애초에 발행되었음을 보장하는 일과는 다른 일입니다.

## 이 프로젝트가 피하려고 만들어진 함정들

아래 각각은 데모에서는 동작하고 프로덕션에서 무는 기본값이거나 지름길입니다.

| 함정 | 무슨 일이 벌어지는가 | 이 프로젝트는 어떻게 하는가 |
| --- | --- | --- |
| `autoAck` / `no_ack=true` | 브로커가 메시지를 처리되기 전에 잊는다 | 어디서나 수동 ack |
| `basic.qos` 없음 | 브로커가 가진 모든 메시지가 컨슈머 메모리에 확정되고, 그중 어느 것도 한가한 동료에게 재분배될 수 없다 | `PREFETCH_COUNT`, 기본값 20 |
| confirm 없는 발행 | 발행은 바이트가 소켓을 떠났다는 뜻일 뿐이다 | dispatcher 에서 confirm 모드 |
| `mandatory` 없는 발행 | 라우팅 불가 메시지가 사라진다 | return 리스너가 로그를 남긴다 |
| 실패 시 requeue | poison 메시지가 큐 맨 앞에서 계속 돈다 | requeue 없이 reject |
| 재시도 큐 하나에 여러 TTL | 재시도 경로에서 head-of-line 블로킹 | 지연마다 큐 하나 |
| 메인 exchange 로 dead letter | 다른 모든 컨슈머가 재시도를 본다 | 컨슈머별 redeliver exchange |
| 재발행 전에 ack | 그 사이에 프로세스가 죽으면 메시지가 없어진다 | confirm 후 ack |
| 한도 없는 큐 | 메모리 알람이 모든 퍼블리셔를 막고 시스템이 멈춘다 | `x-max-length`, 큐마다 선택적으로 |
| `x-overflow` 기본값 방치 | `drop-head` 가 자리를 만들려고 가장 오래된 메시지를 버리며, 이는 조용한 유실이다 | `reject-publish`, 프로듀서가 통보받게 |
| quorum 큐에서 `x-max-length` 를 믿기 | 커밋된 상태를 기준으로 검사하므로 비행 중인 배치가 한도를 넘겨 들어간다 | outbox 가 초과분을 흡수한다 |
| 우선순위 큐에 큰 prefetch | 우선순위는 큐를 재정렬하고, 큰 prefetch 는 큐가 비어 있다는 뜻이다 | 둘은 양립 불가로 문서화 |
| 큐 argument 를 제자리에서 변경 | declare 가 `PRECONDITION_FAILED` 로 실패하고 서비스가 크래시 루프 | `make reset-topology` 가 먼저 삭제한다 |
| 일회성 `VAR=x docker compose up` | 그 컨테이너에만 적용되고, 다음에 compose 가 재생성하면 조용히 사라진다 | 스위치는 `.env` 에 산다 |
| 큐는 복제하고 클라이언트에는 주소 하나만 주기 | 클라이언트가 없이는 안 되는 그 노드보다 큐가 오래 산다 | 모든 클라이언트가 전체 노드 목록을 받는다 |
| 리더를 기본값에 맡기기 | declare 한 클라이언트가 쓴 노드에 전부 몰려서 한 노드가 모든 쓰기를 받는다 | `x-queue-leader-locator: balanced` |
| 타임아웃 없이 confirm 을 기다리기 | quorum 없는 큐와 차단된 퍼블리셔 둘 다 아무 답도 하지 않는다 | `OUTBOX_CONFIRM_TIMEOUT`, 그리고 `connection.blocked` 로깅 |
| `connection.blocked` 무시 | 알람이 멈춤과 똑같이 보여서 원인이 보이지 않는다 | 프로듀서가 차단과 그 이유를 로그로 남긴다 |
| dead letter 를 원래 exchange 로 shovel | dead letter 가 라우팅 키를 바꿔 놓았고 shovel 에는 `mandatory` 가 없어서, 라우팅 불가 재생이 사라진다 | `orders` 에 `alternate-exchange`, 그리고 재생의 기본 목적지는 큐 |
| 끝난 shovel 을 정의된 채 두기 | 종료된 shovel 이 다음 브로커 재시작에서 다시 돈다 | 파라미터를 멈추는 데 그치지 않고 지운다 |
| 클러스터와 클라이언트를 함께 시작 | 큐 멤버십은 declare 시점에 고정되므로, 큐가 레플리카 하나로 만들어지고 완벽히 정상으로 보인다 | 프로듀서가 모든 노드를 기다리고, 하네스는 복제 부족 상태에서 실행을 거부한다 |
| peer discovery 예산 기본값 | 0.5초 간격 열 번은 콜드 스타트에 부족하고, 노드들이 불평 없이 클러스터를 둘 이상 만든다 | `target_cluster_size_hint` 와 1분의 재시도 예산 |
| 크래시를 재현하려고 `docker kill` | `docker stop` 과 같은 데몬 경로를 지나므로 `restart: unless-stopped` 가 컨테이너를 내려간 채로 둔다 | 장애 주입기가 대상을 직접 다시 시작한다 |
| 컨슈머에서 .NET 클라이언트의 자동 복구를 믿기 | 복구 이전 전달에 대한 ack 가 조용히 폐기되어, 브로커가 prefetch 창을 영원히 붙들고 전달이 멈춘다 | 컨슈머가 재접속을 소유하고, 연결마다 세대 하나 |
| Java 클라이언트의 복구가 공짜라고 가정 | 복구는 살아남지만 비행 중이던 전달은 requeue 되어 다시 처리된다 — 매번 | 컨슈머가 중복을 제거하고, 건너뛸 때 그렇다고 말한다 |
| 복구 테스트를 엉뚱한 노드에 겨냥 | 클라이언트가 접속하지 않은 노드를 멈추면 연결이 끊기지 않으므로, 아무것도 검증하지 않고 테스트가 통과한다 | 클라이언트 자신의 연결을 호스팅하는 노드를 멈춘다 |
| 부정 confirm 의 원인을 하나로 말하기 | 가득 찬 한도 큐와 발행 중에 닫힌 채널이 똑같이 도착하고, 큐를 탓하면 독자를 엉뚱한 장애로 보낸다 | 메시지가 둘 다 이름을 댄다 |
| 한도 없는 스트림 | 소비가 레코드를 제거하지 않으므로, 보존 정책 없는 스트림은 디스크가 찰 때까지 자란다 | `x-max-age` 와 `x-max-length-bytes` 둘 다 설정 |
| 스트림을 `first` 부터 읽으며 그것이 맨 처음이라고 가정 | 그것은 아직 보존된 가장 오래된 레코드이고, 잘려 나간 오프셋이나 타임스탬프도 에러 없이 거기서 시작한다 | 그 구멍을 문서화하고 보존 한도를 명시한다 |
| 큐를 삭제하고 컨슈머가 돌아오기를 기대 | subscription 이 큐와 함께 갔고, 토폴로지를 프로듀서가 소유하므로 복구가 재구독하지 않는다 | `reset-topology` 가 컨슈머도 다시 만든다 |
| 파티션의 한쪽만 읽기 | 각 쪽은 나머지를 *down* 으로, 파티션은 없다고 보고하므로, 양쪽이 다시 만날 때까지 장애와 구별할 수 없다 | 양쪽을 다 확인하고, tick 타임아웃을 감안한다 |
| autoheal 이 소수 쪽만 재시작한다고 가정 | 승리 노드 하나를 고르고 다른 모든 노드를, quorum 을 잃지 않은 노드까지 재시작한다 | 문서화하고, 대안으로 `pause_minority` 를 지목 |
| OUTPUT 체인에 `iptables -s` | 거기서 source 는 로컬 노드이므로, 대칭으로 쓴 규칙 쌍이 조용히 나가는 트래픽을 흘려보낸다 | INPUT 에는 `-s`, OUTPUT 에는 `-d` |
| outbox 에서 발행하며 트레이스 하나를 기대 | 발행을 일으킨 요청은 그보다 훨씬 전에 반환되었으므로, 이어 갈 컨텍스트가 스코프에 없다 | traceparent 가 outbox 행에 실려 간다 |
| HTTP 엔드포인트에 .NET OTLP 익스포터 | 기본이 gRPC 라서 아무것도 내보내지 않고 아무 보고도 하지 않으며, 서비스는 모든 트레이스에서 그냥 없다 | `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` |
| Go propagator 를 설정하지 않기 | 기본이 none 이므로 컨텍스트가 어디에도 주입되지 않고, 전부 잘 동작하는 것처럼 보이는 동안 컨슈머마다 자기 트레이스를 시작한다 | propagator 를 명시적으로 설정 |
| classic mirrored 큐 | RabbitMQ 4에서 제거됨 | quorum 큐 |
| 스레드 간 채널 공유 | 채널은 스레드 안전하지 않다 | 컨슈머마다 채널 하나 |
| AMQP URL 끝의 맨 슬래시 | 경로가 vhost 이므로 `.../` 는 *빈* vhost 다. Java 클라이언트는 접속을 거부하고 Go 와 .NET 은 조용히 `/` 로 기본 설정한다 | vhost 를 `/%2F` 로 명시한다 |
| 클라이언트가 재접속한다고 가정 | Java 와 .NET 클라이언트는 스스로 복구하지만 Go 는 아니므로, 퍼블리셔가 브로커 재시작 한 번에 영구히 실패한다 | 프로듀서가 재접속하고 다시 declare 한다 |

## 일부러 여기 없는 것

* **컬렉터.** 트레이스는 Jaeger 로 곧장 갑니다. 샘플링, 배칭, 마스킹, 여러 백엔드로
  분배가 컬렉터의 용도이고, 그중 어느 것도 이 오버레이가 보여 주지 않는 것을 보여 주지
  않을 것입니다.
* **메트릭과 로그.** 내보내는 것은 트레이스뿐입니다. 브로커의 Prometheus 엔드포인트는
  켜져 있고 스크레이프되지 않는데, 그것이 다음에 할 명백한 일입니다.

## 검증된 동작

아래 각각은 추론만 한 것이 아니라 스택에 대고 실제로 돌린 것입니다.

| 점검 | 결과 |
| --- | --- |
| 토폴로지 | quorum 큐 6개, `orders → order.# → accounting` 과 `orders → order.placed.# → notify` |
| 라우팅 | 42인 주문은 notify 에 email 로, 9000인 주문은 전화로 도달 |
| 내구성 | accounting 이 내려간 동안 발행된 주문들이 재시작 시점에 기다리고 있었다 |
| 재시도 사다리 | 시도 0 실패, 정확히 5초 뒤 재시도, 실패, 30초 뒤 재시도, 시도 2에서 성공 |
| 포기 | 파싱 불가 주문이 두 컨슈머 모두에게 reject 되어 `orders.dead` 에 두 번 도착, `x-death` 가 큐 이름과 `reason=rejected` 를 담고 있었다 |
| 무손실 | 실행 중간에 브로커를 멈추고 다시 시작하며 주문 100개: 100개 기록, 발행 안 된 것 0, 100개 저장 |
| 경쟁 컨슈머 | 60개 버스트가 accounting 레플리카 셋에 20/20/20, notify 레플리카 셋에도 다시 20/20/20 |
| single active consumer | 같은 버스트가 60/0/0, 브로커는 컨슈머 3 중 1 활성으로 보고, 그것을 멈추자 다른 하나가 승격되어 다음 버스트를 통째로 받았다 |
| prefetch | 느린 컨슈머 하나를 끼운 60개 주문이 prefetch 1에서 3초, 60에서 16초, 느린 쪽이 1개에서 15개로 |
| 우선순위 | 마지막에 발행한 고액 주문 5개가 prefetch 1에서는 가장 먼저, 25에서는 가장 마지막에 처리 |
| 한도 있는 큐 | `x-max-length=10` 에 accounting 을 멈춘 상태에서 dispatcher 가 거부당하고 재시도하며 이벤트를 outbox 에 남겼다. accounting 을 재시작하니 큐가 빠지고 outbox 가 0으로 |
| quorum 한도는 무르다 | 10으로 제한, 하나씩 넣으면 11에서 멈추고 비행 중인 배치 30개는 전부 들어갔다 |
| 클러스터 | 첫 시작에서 노드 3개가 형성, 큐 7개 전부 멤버 3개로 복제, `balanced` 로 리더 3/2/2 |
| 리더 상실 | 큐를 리드하던 노드를 실행 중간에 멈춤: 주문 100 of 100, 발행 안 된 것 0, 중복 0, 리더 재선출 |
| quorum 상실 | 셋 중 둘 내려감: 발행이 거부되는 것이 아니라 confirm 되지 않기를 멈췄고, outbox 가 그것을 붙들었고, 노드가 돌아온 뒤 약 10초에 백로그가 빠졌다 |
| 노드 재합류 | 돌아온 노드가 개입 없이 큐 7개 전부의 멤버로 복귀 |
| 메모리 알람 | 한 노드의 알람에 퍼블리셔가 클러스터 전역으로 차단되는 동안 컨슈머는 메시지 60개를 0까지 빼냈고, 프로듀서는 `reason="low on memory"` 를 로그로 남겼다 |
| shovel 재생 | `orders.dead` 에 심은 유효한 주문이 `accounting` 으로 재생되어 Postgres 에 기록 |
| 라우팅 불가 재생 | dead letter 를 원래 exchange 로 shovel 하니 6개 중 6개를 조용히 잃었고, alternate exchange 를 두자 같은 재생이 2개 중 2개를 `orders.unroutable` 에 넣었다 |
| .NET 컨슈머 복구 | 영구히 멈추게 했던 그 장애에서 이제 빠진다: 주문 180개와 accounting 항목 180개로 51 → 36 → 21 → 6 → 0, 발행 안 된 것 없음 |
| 대조 | 일곱 시나리오가 함께 통과: 각각 주문 60개, 전부 기록되고 저장되며, 발이 묶인 것도 라우팅 불가도 없음 |
| 스트림 대 큐 | accounting 이 자기 큐를 0까지 뺀 뒤에도 스트림은 레코드 20개를 그대로 들고 있었고, 같은 셋을 `first` 에서, 오프셋 `2` 에서, `1m` 전에서 서로 방해 없이 다시 읽었다 |
| 스트림 보존 | 30 KB로 제한, 주문 360개 발행: 117개 보존, `first` 가 오프셋 252에서 시작, 오프셋 `5` 와 `2h` 전도 둘 다 조용히 거기서 시작 |
| 스트림 prefetch | prefetch 없는 컨슈머는 거부된다: `PRECONDITION_FAILED - consumer prefetch count is not set for stream queue` |
| 파티션 | 모든 노드가 살아 있는 채로 클러스터 분할: 소수 쪽은 아무도 섬기지 못하고 발행이 멈췄으며, 다수 쪽은 계속했고, 모든 클라이언트가 스스로 그쪽으로 옮겼고, 주문 60 of 60 이 대조되었으며 정점에서 54개가 발이 묶였다 |
| autoheal | winner `rabbit@rabbitmq2`, losers `[rabbit@rabbitmq, rabbit@rabbitmq3]` — 다수 쪽 노드까지 포함 — 그리고 115초 뒤 다시 온전한 클러스터 |
| 디스크 알람 | 메모리 알람과 동일: 퍼블리셔 차단, 올라간 동안 메시지 20개가 0까지 빠짐, 구별할 단서는 `reason="low on disk"` 뿐 |
| 트레이싱 | 주문 하나가 Go, Kotlin, C# 을 지나는 트레이스 하나. 재시도하는 주문은 18개 span 이고 그 틈이 정확히 5초와 30초 단이며, poison 주문은 `basic.reject` 로 끝나는 5개 span |
| Java 컨슈머 복구 | 같은 장애를 accounting 자신의 노드에 겨냥: 장애 시점에 ack 되지 않은 20건, 이후 큐는 0으로, 주문 35개 기록, requeue 된 전달은 `already recorded` 건너뛰기로 확인 |
| Go 퍼블리셔 confirm | 지속 부하 중 퍼블리셔의 노드를 kill: 장애 구간을 지나 주문 11,520개, 이후 발행 안 된 것 0, accounting 항목이 빠진 주문 없음 |

위 표의 함정 대부분은 문서를 읽어서가 아니라 이 테스트들을 돌려서 찾은 것입니다 —
당연한 기대를 뒤집는 둘까지 포함해서 말입니다. prefetch 는 컨슈머 하나가 큐를 움켜쥐게
만들지 않고, quorum 큐의 `x-max-length` 는 단단한 한도가 아닙니다.

## 구성

```text
src/producer/       Go: HTTP API, outbox, 토폴로지, confirm 하는 dispatcher
src/accounting/     Kotlin: 재시도 사다리, 멱등성, Postgres
src/notify/         C#: prefetch, 수동 ack, 라우팅 키에 따라 갈리는 동작
src/rabbitmq/       Prometheus 플러그인을 켠 브로커 이미지
src/postgres/       orders, outbox, 컨슈머 부기용 스키마
test/               무손실, 노드 상실, 파티션, prefetch, 우선순위, 재생, 스트림, 트레이스
compose.scale.yaml      컨슈머별 레플리카
compose.straggler.yaml  일부러 느린 컨슈머 하나, prefetch 테스트용
compose.cluster.yaml    브로커 노드 3개, 그리고 그 전부를 가리키는 클라이언트
```

<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->

# マルチスレッドによるメッセージ消費

Igor Buzatović氏による記事
[Multi-Threaded Message Consumption with the Apache Kafka Consumer][article]
(Confluent, 2020年8月) で説明されているスレッドモデルの実装です。議論ではなく、モデル間の違いを実際に測定できるように、このデモのブローカーに対して構築されています。

[article]: https://www.confluent.io/blog/kafka-consumer-multi-threaded-messaging/

このラボはオプトイン形式です。デモに機能を追加するものではなく、明示的に要求しない限り、ここでは何も実行されません。

```shell
# The file set the demo is already running with, plus the lab. Naming the service is
# not optional: a bare `up -d` against a narrower file set than the running demo
# recreates services whose resolved config differs -- otel-collector loses its
# observability config that way.
COMPOSE="docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml -f compose.observability.yaml -f compose.extras.yaml"

$COMPOSE -f compose.kafka-consumer.yaml build consumer-lab
$COMPOSE -f compose.kafka-consumer.yaml up -d consumer-lab

./src/kafka/consumer-lab.sh topics
./src/kafka/consumer-lab.sh seed 300
./src/kafka/consumer-lab.sh run multi-threaded
```

以下のすべては、4コアのマシン上で、単一ブローカーのデモを使用し、3つのパーティションを持つ300レコードのトピックに対して測定したものです。各レコードの処理には100〜150msを要します。測定値は環境によって異なりますが、それらの関係性は変わらないはずです。すべてを一度に再現するには、以下を実行してください：

```shell
./test/kafka-consumer-tests.sh                 # all six
./test/kafka-consumer-tests.sh poll-interval   # or one of them
```

それぞれは、読み取るための出力ではなく、アサーション（検証）を行うシナリオです。各シナリオは独自のトピックをシードするため、デモの `orders` トラフィックや、フィーチャーフラグ、ロードジェネレーターを必要としません。

| シナリオ | 検証内容 |
| --- | --- |
| `models` | 同じ300レコードに対する3つのモデル：`naive-pool` は1つのパーティションを複数のスレッドで同時に実行して順序を入れ替えます。他の2つは1パーティションにつき1スレッドを維持します。`thread-per-consumer` は、他のモデルがループを空けたままにする一方で、pollループをブロックします。 |
| `poll-interval` | `max.poll.interval.ms` 内に終了できないバッチが発生した場合、`thread-per-consumer` はコンシューマーグループのメンバーシップを失いますが、`multi-threaded` は何も失いません。 |
| `pause` | 記事のモデルから `KafkaConsumer.pause()` だけを取り除くと、まだ処理中のパーティションに対して2つ目のタスクが開始されてしまいます。 |
| `rebalance` | 2つ目のインスタンスが参加した場合：`ConsumerRebalanceListener` がいれば重複を抑えられますが、これがないとリバランス時に最後の定期的なコミットから再処理が行われます。 |
| `crash` | レコードの処理中に `SIGKILL` を送った場合：`naive-pool` は、処理が行われる前にオフセットがコミットされていたレコードを失います。`multi-threaded` はレコードを失う代わりに、レコードを重複して処理します。 |
| `retry` | pollスレッド上で「成功するまでリトライ」を行うとメンバーシップを失いますが、pollスレッド以外で行えば失いません。 |

`poll-interval` は、このラボ以外でも知っておく価値のある項目です。なぜなら、これはデモを実行せずに第4章の「低速コンシューマーの排除（eviction）」を再現する方法でもあるからです。1回のpollにつき約125msかかるレコードを100件処理する場合、10秒の期限に対して約12秒の作業量となります：

```text
thread-per-consumer: evictions=6 processed=300
  PASS  thread-per-consumer was evicted for missing the poll deadline
multi-threaded: evictions=0 processed=300
  PASS  multi-threaded finished all 300 records without an eviction
```

作業量、期限、レコードはすべて同じですが、あるモデルは6回排除され、もう一方のモデルは全く気づきません。排除自体は、クライアント自身のログに異なるレベルの2行として表示されます。これは、Kafkaのロガーをフィルタリングしているサービス内でこれを探す際に重要になります。

```text
WARN  ConsumerCoordinator - consumer poll timeout has expired. This means the
      time between subsequent calls to poll() was longer than the configured
      max.poll.interval.ms ...
INFO  ConsumerCoordinator - Member ... sending LeaveGroup request to
      coordinator ... due to consumer poll timeout has expired.
```

---

## 問題点

Kafka のコンシューマーはスレッドセーフではないため、一般的なコンシューマーアプリケーションの構成は「1つのコンシューマーに対して1つのスレッド」となります。つまり、無限ループ内で `poll()` を呼び出し、取得したデータを処理するという形です。これは優れた設計です。パーティションからのレコードは、それをフェッチしたスレッドによってパーティション内の順序通りに処理されるため、パーティションごとの**処理順序**が保証されます。また、オフセットは `poll()` 内で、かつ*前回の* `poll()` によって返されたレコードに対してのみコミットされるため、**少なくとも1回の（at-least-once）**配信も容易に実現できます。

しかし、1つのレコードの処理に長い時間がかかる場合には対応できません。2つの `poll()` 呼び出しの間の間隔は、`max.poll.interval.ms`（デフォルトでは5分）によって制限されています。これを超えると、ブローカーはそのメンバーを「死亡」したと判断し、そのメンバーがまだ作業中であるにもかかわらず、グループのリバランスを実行してしまいます。

これに対しては、`max.poll.records` を小さくしたり、`max.poll.interval.ms` を大きくしたりすることで調整が可能であり、処理時間が予測できる場合にはそれが正しい解決策となります。しかし、レイテンシを制御できない外部システムの応答待ちなどで処理時間が予測できない場合には、本記事では「poll スレッドでの処理自体を停止する」という解決策を提示します。

## 3つのモデル

| モデル | 内容 |
| --- | --- |
| `thread-per-consumer` | ベースラインとなるモデル。1つのスレッドがポーリングと処理を行います。 |
| `naive-pool` | すべてのレコードをスレッドプールに渡すモデル。オートコミットは有効のままです。この記事で名前が挙げられ、否定されている手法です。 |
| `multi-threaded` | 本記事で提案する設計。固定のスレッドプールを使用し、パーティションごとに1つのタスクを割り当てます。タスクの実行中はパーティションを一時停止（pause）し、オフセットはタスクによって追跡され、ポーリングスレッドによってコミットされます。 |

### 同条件（300レコード）での測定結果

```text
thread-per-consumer: rate=7.9/s   maxPerPartition=1  outOfOrder=0   maxPollGapMs=12908
naive-pool:          rate=29.1/s  maxPerPartition=4  outOfOrder=53  maxPollGapMs=119
multi-threaded:      rate=20.8/s  maxPerPartition=1  outOfOrder=0   maxPollGapMs=104
```

ここから読み取れることが3つあります。

**`maxPollGapMs`** は、2つのポーリング間の観測された最大の間隔であり、`max.poll.interval.ms` の比較対象となる数値です。シングルスレッドモデルでは、1つのバッチ内で12.9秒を費やしました。両方のスレッドモデルとも、ポーリングのタイムアウトに近い値を維持しており、これがこの設計の主な動機となっています。

**`maxPerPartition`** は、ある1つのパーティションから同時にレコードを処理したスレッドの最大数です。`naive-pool` は4に達し、53個のレコードの順序が入れ替わりました。これはチューニングによる副産物ではなく、モデルそのものの特性です。

**この記事のモデルは、naiveなモデルよりも低速ですが、これは欠陥ではありません。** このモデルはパーティションごとに1つのタスクを実行するため、並列性は割り当てられたパーティション数によって制限されます（ここでは4スレッドのプールに対して、パーティション数は3です）。記事には次のように直接的に記されています。「各パーティションのレコードは順次処理されるため、パーティション数が少ないとCPUの利用率が低下する可能性があります」。順序性を確保するためのコストとして、スループットは29/sから21/sへと低下します。これ以上の並列性を求める場合は、スレッド数を増やすのではなく、パーティション数を増やす必要があります。

---

## この記事のモデルの仕組み

ポーリングループは3つの処理を行い、レコードの処理自体は行いません。

```kotlin
while (!stopped.get()) {
    val records = consumer.poll(Duration.ofMillis(100))
    handleFetchedRecords(records)   // group by partition, submit a task each, pause
    checkActiveTasks()              // collect offsets, resume finished partitions
    commitOffsets()                 // at most once every commit interval
}
```

3つのメカニズムによって、その正確性が保たれています。このラボでは、それぞれのメカニズムを切り替えることができます。なぜなら、あるメカニズムが何のためにあるのかを理解する最も早い方法は、それがない場合に何が起こるかを観察することだからです。

### 1. `pause()` — パーティションごとに一度に一つのタスクを実行する

`executor.submit()` は即座に値を返すため、次の `poll()` が実行される頃には、まだタスクが開始されていない可能性があります。何らかの介入を行わずに `poll()` が同じパーティションからさらにレコードを返すと、そのパーティションに対して2つ目のタスクが開始されてしまい、パーティションごとの順序性が失われてしまいます。そのため、タスクに割り当てられたばかりのパーティションを一時停止（pause）し、タスクが完了を報告した後に再開（resume）するようにします。

```shell
CONSUMER_LAB_PAUSE=false ./src/kafka/consumer-lab.sh run multi-threaded
```

```text
pause=true : maxPerPartition=1  outOfOrder=0
pause=false: maxPerPartition=4  outOfOrder=185
```

この呼び出しを一つ削除すると、この記事のモデルはナイーブなものになってしまいます。

### 2. タスクによって追跡され、poll スレッドによってコミットされるオフセット

ここではオートコミットは選択肢に入りません。オートコミットは `poll()` の内部で実行されますが、現在の `poll()` はレコードの処理がまだ続いている間に実行されるため、未完了の作業を完了済みとして承認してしまうことになるからです。このモデルではオートコミットは無条件で無効化されており、`CONSUMER_LAB_AUTO_COMMIT` スイッチがそこに到達しないよう意図的に設計されています。

その代わりに、各 `Task` が到達したオフセットを公開し、poll スレッドが `checkActiveTasks()` でそれらを収集します。そして `commitOffsets()` がそれらを送信します。ただし、送信は非同期で行われ、最大でも5秒に1回となります。なぜなら、現在は自由に回転し続けるループの各イテレーションごとにコミットを行うと、膨大な無駄なトラフィックが発生してしまうからです。

公開されるオフセットは、最後に処理されたオフセットではなく、**最後に処理されたレコードの次のオフセット**です。コミットされたオフセットは「どこから再開するか」を示すものです。この2つを混同すると、コミットごとにパーティションあたりちょうど1つのレコードが重複して再生されてしまいます。

この設計によって得られるメリットは、処理中の作業がある状態でプロセスが停止したときに明らかになります。コンシューマーを起動から14秒後に `SIGKILL` で停止させ、再起動して、処理された内容とトピック内にあった内容を比較してみましょう。

```text
naive-pool      duplicates=0   stillPending=0   LOST=204
multi-threaded  duplicates=18  stillPending=60  LOST=0
```

単純なモデルでは、一度も処理していない204個のレコードのオフセットをコミットしてしまいました。コンシューマーラグはゼロになり（グループは処理が完了したと判断します）、それらのレコードが再び読み取られることは二度とありません。一方、この記事のモデルでは、代わりに18個のレコードが重複して処理されました。これが「少なくとも1回の（at-least-once）」の仕組みです。作業は繰り返されますが、何も失われることはありません。

「処理されていない」ことと「失われた」ことは異なる点に注意してください。これらを区別するにはコンシューマーラグが必要です。`multi-threaded` の実行終了時には60個の未処理レコードがありましたが、それらはすべて保留状態（未コミット）であり、次回の実行時に読み取られました。これらを損失としてカウントするのは誤りです。

### 3. `ConsumerRebalanceListener` — 手放す前に完了とコミットを行う

`poll()` が処理と並行して実行されるようになったため、タスクがまだ処理中の間に、リバランスによってパーティションが別のコンシューマーに移動してしまう可能性があります。
`onPartitionsRevoked` は poll スレッド上で呼び出されるため、そこで `commitSync()` を実行しても安全です。また、これが 2 つのステップで実行されるのには理由があります。

```kotlin
// 1. Ask every task on a revoked partition to stop. Returns immediately, so they all
//    finish their current record in parallel rather than one after another.
for (partition in partitions) activeTasks.remove(partition)?.let { it.stop(); ... }

// 2. Only now wait. This blocks the poll thread, and waiting too long here is itself
//    a way to exceed max.poll.interval.ms.
stoppedTasks.forEach { (partition, task) -> ... task.waitForCompletion() ... }
```

停止するということは、「与えられたバッチの後」ではなく、「現在処理中のレコードの後」を意味します。これはタスクのループ内でレコードごとにチェックされます。この違いが、リバランスが 1 つのレコードを待つのか、それとも 100 個のレコードを待つのかという差になります。

```shell
CONSUMER_LAB_REBALANCE_LISTENER=false ./src/kafka/consumer-lab.sh run multi-threaded
```

実行中に 2 番目のインスタンスが参加した場合（300 レコード）：

```text
rebalanceListener=true : duplicates=0    lost=0
rebalanceListener=false: duplicates=170  lost=0
```

リスナーがない場合、実行中のワークは停止もコミットもされません。そのため、パーティションを引き継いだコンシューマーは、前回の定期的なコミットから再開することになります。つまり、最大 5 秒分の作業がやり直しになってしまいます。どちらにせよデータが失われることはありませんが、リスナーを使うかどうかは「どれだけの作業が重複するか」に関わる問題なのです。

### `Task` 状態マシン

タスクはプールにピックアップされる前にキャンセルされる可能性があるため、1つではなく3つのフラグを使用しています。`submit()` はタスクをキューに入れるだけであり、そのキューの中に留まっている間にリバランスによってパーティションが取り消される可能性があるからです。一度も開始されていないタスクに対して `stop()` を呼び出した場合、即座に完了（コミットするものがない状態）させなければなりません。そうしないと、`waitForCompletion()` が永遠に待ち続け、ポーリングスレッドを道連れにしてしまいます。

`src/kafka/consumer-lab/src/test/kotlin/consumerlab/TaskTest.kt` では、稼働中のブローカーに対して意図的に発生させることが難しい4つのケースをカバーしています。具体的には、コミット済みオフセットのオフバイワン（1の誤差）、開始前のキャンセル、バッチ処理中のキャンセル、そして完了後の `stop()` です。

> 記事のリストとの意図的な違いが1つあります。この実装の `run()` は、`startStopLock` を解放せずにその内部から return します。記事のフローでは、`stop()` はタスクごとに最大1回しか呼び出されないためデッドロックは発生しませんが、それは依存すべき特性ではありません。この実装では `finally` ブロックでロックを解放しています。

---

## 処理失敗のハンドリング

この記事では、処理できないレコードに対して3つのオプションを挙げています。コンシューマーを停止させる、デッドレターキューに転送する、あるいは成功するまでリトライする、という選択肢です。これら3つはすべて、ここでは `CONSUMER_LAB_ON_ERROR` を通じて利用可能です。

スレッドモデルが決定するのは「成功するまでリトライする」という選択肢です。ポーリングスレッドにおいて、リトライを行うたびにポーリングに費やす時間が失われます。

```text
                     evictions  processed in 45s
thread-per-consumer     4              5
multi-threaded          0             22
```

レコードの半分が失敗し、10秒の `max.poll.interval.ms` に対して4秒ごとにリトライを行うケースを考えます。シングルスレッドのコンシューマーは4回グループから除外され、5つのレコードしか処理できませんでした。一方、この記事のモデルでは、ポーリングループがリトライ待ちになることがないため、一度も除外されることはありませんでした。

これは、スループットの数値には表れない設計上の利点です。マルチスレッドモデルを採用することで、あるレコードの処理にどれだけの時間がかかっても、他の処理を妨げないようにできるのです。

---

## 実習の実行

```shell
./src/kafka/consumer-lab.sh topics                 # create input, processed, dlq
./src/kafka/consumer-lab.sh seed 300               # 300 records over 30 keys
./src/kafka/consumer-lab.sh run multi-threaded     # start it and follow the log
./src/kafka/consumer-lab.sh verify                 # duplicates and losses
./src/kafka/consumer-lab.sh lag                    # consumer lag
./src/kafka/consumer-lab.sh reset                  # wipe topics and offsets
```

`verify` は、このラボが書き込んだレコードを、処理が完了するたびに読み取り、以下の内容を報告します。

```text
  in the input topic : 300
  processed (writes) : 471
  distinct records   : 300
  duplicates         : 171
  still pending (lag): 0
  LOST               : 0
```

シードデータではなく、デモの実際のトラフィックに対して実行するには、ラボの対象を `orders` に指定してください。値はバイト配列としてデシリアライズされ、中身は検査されないため、protobuf のペイロードが原因で問題が発生することはありません。

```shell
CONSUMER_LAB_TOPIC=orders ./src/kafka/consumer-lab.sh run multi-threaded
```

### 設定

| 変数 | デフォルト値 | 内容 |
| --- | --- | --- |
| `CONSUMER_LAB_MODEL` | `multi-threaded` | `thread-per-consumer`、`naive-pool`、または `multi-threaded` |
| `CONSUMER_LAB_THREADS` | CPU数 | 固定プール（fixed pool）のサイズ |
| `CONSUMER_LAB_EXECUTOR` | `platform` | `platform`（固定プール）または `virtual`（タスクごとにスレッドを生成）。2つのプールモデルのみで使用可能 |
| `CONSUMER_LAB_PROCESSING_MS` | `100` | 1レコードあたりの処理時間 |
| `CONSUMER_LAB_PROCESSING_JITTER_MS` | `50` | 上記に加算される一様なジッター |
| `CONSUMER_LAB_MAX_POLL_RECORDS` | `100` | `max.poll.records` |
| `CONSUMER_LAB_MAX_POLL_INTERVAL_MS` | `300000` | `max.poll.interval.ms` |
| `CONSUMER_LAB_AUTO_COMMIT` | `true` | 2つの比較モデルのみで使用可能。`multi-threaded` では強制的にオフになります |
| `CONSUMER_LAB_COMMIT_INTERVAL_MS` | `5000` | 記事内でハードコードされていた5秒間を、調整可能な設定値に変更 |
| `CONSUMER_LAB_PAUSE` | `true` | 記事のモデルから `pause()`/`resume()` を削除 |
| `CONSUMER_LAB_REBALANCE_LISTENER` | `true` | リバランスリスナーを削除 |
| `CONSUMER_LAB_FAIL_RATE` | `0` | 処理中に例外が発生するレコードの割合 |
| `CONSUMER_LAB_ON_ERROR` | `retry` | `retry`、`dlq`、または `stop` |
| `CONSUMER_LAB_TRACK` | `true` | 処理されたレコードごとにレコードを書き込み、`verify` でカウントできるようにする |
| `CONSUMER_LAB_STOP_AFTER` | `0` | 指定したレコード数に達した後に停止。`0` の場合は停止されるまで実行 |

### レポート行の読み方

```text
model=multi-threaded processed=300 rate=20.8/s assigned=3 maxPerPartition=1 \
    outOfOrder=0 maxPollGapMs=104 sinceLastPollMs=58 rebalances=0
```

* **`maxPerPartition`** — 1つのパーティションに対して同時に動作したスレッドの最大数です。これが1を超える場合、パーティション内の順序性は失われていることを意味します。
* **`outOfOrder`** — 同じパーティション内のより後のレコードよりも後に処理が完了したレコードの数です。パーティションが割り当てられるたびにウォーターマークがリセットされるため、リバランス後に正当に再再生されたレコードはここにはカウントされません。それらは `rebalances` で確認できます。
* **`maxPollGapMs`** — これまでに発生したポーリング間の最大のギャップです。これはギャップを「終了」させるポーリングによってのみ更新されるため、現在低速なバッチ処理の中で止まっているコンシューマーは、まだ以前の小さなギャップを報告している状態になります。
* **`sinceLastPollMs`** — 現在進行中のギャップをリアルタイムで読み取った値です。これが `max.poll.interval.ms` を超える原因となる値であり、両方の値が表示されている理由でもあります。

---

## 仮想スレッドにおけるスワッピング — JDK 21 および 25

3つのモデルのうち2つはスレッドプール上で動作するため、「プールがなくなったらどうなるか」という問いに対して、このラボは答えを出すことができます。このラボのタスクは CPU 負荷型ではなくブロッキング型であるため、この目的に適しています。具体的には、`Processor.doWork` がスリープした後に同期的なプロデューサー送信を行います。スリープ中の仮想スレッドはキャリアスレッドを解放するため、もしスレッドが不足していた場合、制限を取り除くことでその効果が現れます。

`CONSUMER_LAB_EXECUTOR` でこれを切り替えます。

| value | workers | 実行中のレコード数の上限 |
| --- | --- | --- |
| `platform` (デフォルト) | `CONSUMER_LAB_THREADS` の固定プール | プールサイズ。残りはキューで待機します |
| `virtual` | タスクごとに1つの仮想スレッド（プールもキューもなし） | モデルが許容する限り。`CONSUMER_LAB_THREADS` は意味をなさなくなります |

**2つのモデルで答えが異なること、それこそが重要なポイントです。**

* `naive-pool` は**レコードごと**に1つのタスクをサブミットするため、プールサイズが上限となります。プールがない場合、フェッチした全レコードが一度に実行中の状態になり得ます。`max.poll.records` のデフォルトは 100 なので、2つのスレッドで50回のウェーブを要していた作業が、1回で完了することになります。
* 本記事の `multi-threaded` は**パーティションごと**に1つのタスクをサブミットし、そのパーティションの処理が終わるまで一時停止します。上限はパーティション数です。スレッドを無制限に与えても、パーティションが3つであれば上限は3つのままです。

仮想スレッドが役立つのは、スレッドが不足していた場合に限られます。両方のモデルを並行して実行するのが今回の演習です。一方の上限は上昇し、もう一方は全く動きません。「制約となっていたのはスレッドではなかった」という事実を見つけ出すことこそが、通常より価値のある結果となります。

```shell
./src/kafka/consumer-lab.sh topics
./src/kafka/consumer-lab.sh seed 300

# one model at a time
CONSUMER_LAB_EXECUTOR=virtual ./src/kafka/consumer-lab.sh run naive-pool

# both models on both executors, same records
./test/kafka-consumer-tests.sh executors
```

`executors` シナリオがアサートしているのは、**時間ではなくカウント**です。スループットは負荷の高いノート PC 上では変動しますが、1つのパーティション内で一度に処理されるレコード数 (`maxPerPartition`) は変動しません。したがって、`naive-pool` はその数値が上昇したときにパスし、`multi-threaded` はエグゼキュータを切り替えてもその数値が **1 のまま維持されている**ときにパスします。どちらの場合もレートは出力され、メカニズムが予測する方向、つまり「遅くならないこと」のみがチェックされます。

### なぜ2つのJDKが必要なのか

```shell
COMPOSE="docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-consumer.yaml"

$COMPOSE build consumer-lab                                        # JDK 21
$COMPOSE -f compose.kafka-consumer-jdk25.yaml build consumer-lab   # JDK 25
```

**スリープ**している仮想スレッドは問題ありません。しかし、**`synchronized` ブロック内**でブロックするスレッドは問題です。JDK 24 の JEP 491 で、その期間中のキャリアスレッドのピン留め（pinning）が解消されるまでは、そのメリットが完全に失われてしまいます。ここでの処理は同期的なプロデューサーの送信で終了しますが、Kafka プロデューサーには、バッファが一杯になった際にモニターを保持したまま待機するパスが存在します。

したがって、**JDK 21 での結果が null であっても、それ単体では判断できません。** ワークロードにメリットがないのか、あるいは JDK 21 がピン留めしてしまったのか、そのどちらかを意味している可能性があるからです。JDK 25 で同じ実行を行えば、これら2つを区別できます。JDK 21 でのピン留めを直接確認するには、以下を実行してください。

```shell
CONSUMER_LAB_EXECUTOR=virtual \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -Djdk.tracePinnedThreads=full" \
    ./src/kafka/consumer-lab.sh run naive-pool
```

イメージ名は意図的に変えています (`-consumer-lab-jdk25`)。両方に同じタグを使用すると、JDK 25 のビルドが JDK 21 を上書きしてしまい、次にオーバーレイなしで実行した際に、JDK 25 を実行しているにもかかわらず JDK 21 上で実行していると報告されてしまうためです。

### ここにはまだ意図的に記載していないこと

このリポジトリ内の他のテーブルには、測定された数値が記載されています。しかし、このセクションには数値がありません。なぜなら、ここは Docker がない環境で作成されたものであり、実行していない数値を、実行済みの数値の隣に並べるべきではないからです。上記の 2 つのコマンドを実行すると、4 つの組み合わせすべてに対して `rate` と `maxPerPartition` が生成されます。それらの測定値はここに記載される予定です。実行中に注意すべき点が 2 つあります。

* **メモリ。** プラットフォームスレッドのスタックはヒープの外、コンテナの 400M の中に存在します。プラットフォームモデルが数十個のスレッドを必要とし、その差が `docker stats` に現れるまで、パーティション数 (`CONSUMER_LAB_PARTITIONS`) を増やしてみてください。
* **パーティション数。** 本記事のモデルにおいて、仮想スレッドが意味を持つ唯一の条件は、スレッド数よりもパーティション数が多い場合です。パーティション数が 3 のときに何も起こらないのは、実験の失敗ではなく、正しい結果です。

## まとめ

この記事の要約であり、これに矛盾する内容はありません：

* 1つのパーティションからのレコードは、一度に1つのスレッドによって処理されなければなりません。
* オフセットは、レコードの処理が完了した後にのみコミットされます。
* 処理が poll スレッドから離れる場合、リバランスを明示的に処理する必要があります。

実際に計測してみて、追加すべき点が2つあります：

* この記事のモデルは、3つの中で**最も速いわけではありません**。正しさを維持した中では最も高速なモデルであり、その限界はプールサイズではなくパーティション数によって決まります。
* シングルスレッドモデルは時代遅れではありません。構造的に正しさが保証されており、上述した問題に対処するためのコードを必要としません。マルチスレッドモデルを採用するのは、処理時間が長く、予測不能なため `max.poll.records` や `max.poll.interval.ms` を適切に調整して動作させることが困難な場合にすべきであり、それ以前の段階では避けてください。

パーティションよりも下の単位で作業を細分化する代替アプローチについては、この記事では Confluent Parallel Consumer を紹介しています。ここでは実装していません。

## コードの場所

| パス | 内容 |
| --- | --- |
| `src/kafka/consumer-lab/src/main/kotlin/consumerlab/Task.kt` | 本記事の `Task`。開始/停止/終了の状態遷移マシンが含まれます |
| `.../MultiThreadedConsumer.kt` | 本記事の poll ループとリバランスリスナー |
| `.../ThreadPerConsumer.kt` | シングルスレッドのベースライン |
| `.../NaivePoolConsumer.kt` | 本記事で否定しているアプローチ。比較測定のために残してあります |
| `.../Stats.kt` | 並行性と順序に関する計測処理 |
| `.../Processor.kt` | シミュレートされたワーク、および3つのエラーハンドリングのオプション |
| `src/kafka/consumer-lab.sh` | ランナー: `topics`, `seed`, `run`, `verify`, `lag`, `reset` |
| `test/kafka-consumer-tests.sh` | 上記6つの実験をアサーションとして実装したもの |
| `compose.kafka-consumer.yaml` | オプションのオーバーレイ |

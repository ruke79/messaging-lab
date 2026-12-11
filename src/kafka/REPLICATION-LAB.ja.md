<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->

# レプリケーション・ラボ — このトピックにはいくつのレプリカが必要ですか？

第7章では、レプリケーションファクタに関する問いに対して、「通常は3つ」という経験則で答えています。しかし、より重要なのはその「理由」です。それは誰も書き留めようとしない表のようなものです。つまり、`replication.factor` と `min.insync.replicas` の組み合わせごとに、ブローカーが1台停止したとき、あるいは2台停止したときに、何が正常に動作し続けるのか、という表です。

このラボでは、実際に検証を行うことでその表を作成します。これは Spring Boot アプリケーション（Gradle, Java 17, Spring Kafka）であり、実行スクリプトがブローカーを停止させながら、独自の `repl-lab.*` トピックに対してあらゆる組み合わせの書き込みと読み込みを行います。

```sh
make start-kafka-brokers                       # three brokers, nothing else
./src/kafka/replication-lab.sh build
./src/kafka/replication-lab.sh matrix          # the whole table
./src/kafka/replication-lab.sh durability      # why replicas, not fsync
./src/kafka/replication-lab.sh phase 1         # one phase, one broker down
./src/kafka/replication-lab.sh summary         # reprint the last table
./src/kafka/replication-lab.sh reset           # delete the lab's topics and state
```

ラボ自体がブローカーを停止させることはありません。停止を行うのは `replication-lab.sh` であり、途中で中断された場合でも、終了時にブローカーを再起動するように設計されています。

## 表

3台のブローカー、トピックあたり6つのパーティション、フェーズごとに30レコード、
`acks=all`、冪等プロデューサー、`unclean.leader.election.enable=false` の条件下で測定：

| topic settings | 0 brokers down | 1 broker down | 2 brokers down |
| --- | --- | --- | --- |
| **RF=1 minISR=1** | writes OK | **partial 20/30**, 9 unreadable | **partial 8/30**, 27 unreadable |
| **RF=2 minISR=1** | writes OK | writes OK | **partial 22/30**, 23 unreadable |
| **RF=2 minISR=2** | writes OK | **partial 8/30** | **refused**, 4 unreadable |
| **RF=3 minISR=1** | writes OK | writes OK | **writes OK** |
| **RF=3 minISR=2** | writes OK | **writes OK** | refused |
| **RF=3 minISR=3** | writes OK | **refused** | refused |

```text
PASS  RF=1 loses something the moment any broker goes: its partitions have nowhere else to be
PASS  RF=2 with minISR=2 degrades on one failure: every partition that had a replica there stops taking writes
PASS  RF=3 with minISR=2 rides out one failure with no degradation at all
PASS  RF=3 with minISR=3 has no headroom: one failure and every partition refuses writes
```

**RF=3 かつ minISR=2 の設定は、ブローカーがダウンしても一切の劣化なしに生存できる唯一の行です。** この表を目の前にしたとき、これが第7章の経験則となります。そして、表の他の行は、なぜ他の選択肢が劣っているのかを示しています。

- **RF=1** は耐久性の設定ではなく、設定がない状態です。ブローカーが故障するたびに、そのパーティションも失われます。
- **RF=2 minISR=1** は、2回目の故障が起こるまでは問題なさそうに見えますが、1つのコピーにしか存在しない書き込みを承認してしまいます。つまり、あと1回の故障で失われる可能性のあるコピーに対して承認を行っているのです。
- **RF=2 minISR=2** は、耐久性と脆弱性を併せ持っています。複製できない書き込みは決して承認しませんが、最初の故障が発生した時点で書き込みの受け入れを停止してしまいます。
- **RF=3 minISR=1** は、*書き込み*に関しては2つの故障に耐えられますが、RF=2 minISR=1 と同様に、構成が劣化している間は単一のコピーへの書き込みを承認してしまいます。
- **RF=3 minISR=3** は、minISR=2 と同じ耐久性を持ちながら、可用性は全くありません。`minISR = RF` という構成は、構造上、余裕（ヘッドルーム）がないことを意味します。

### 表の中で間違いやすい2つのポイント

**失敗の一般的な形態は「拒否（refused）」ではなく「部分的（Partial）」なものです。** 3つのブローカーにわたって6つのパーティションがある場合、ブローカーが1つ失われてもトピック全体が停止することはありません。停止するのは、そこにレプリカがあったパーティションです。RF=2 minISR=2 の設定では、30回の書き込みのうち8回が失敗しましたが、30回中0回ではありませんでした。RF=3 のトピックのみが、1つの障害で「すべて」を拒否します。なぜなら、3台のブローカーからなるクラスターでは、すべての RF=3 パーティションがすべてのブローカーにレプリカを持っているからです。このラボの最初のバージョンでは、RF=2 minISR=2 の場合に「拒否」されると断定していましたが、これは完全に正しい実行結果に対して誤った判定を下していました。

**「読み取り不可（Unreadable）」は「消失（lost）」ではありません。** ここでのブローカーは停止しているだけで破壊されているわけではないため、レプリカがすべて停止中のブローカーにあるレコードは、ブローカーが再起動したときに復帰します。この列は、「その瞬間」にコンシューマーが読み取れないものをカウントしています。真の消失には、ディスクが二度と戻ってこないことが必要です。これこそが、レプリケーションファクタを1以上に設定することで防ごうとしている事象そのものですが、それはまた別の話であり、これらを混同すると、このテストが示している内容を誇張することになってしまいます。

## なぜリーダーでの fsync ではなくレプリカなのか

第7章では、内容を理解するまでは少し不安に感じるような指摘が繰り返されています。

> Kafka は、メッセージを受け取ったレプリカの数に基づいて、ディスクに永続化されていないメッセージを承認（acknowledge）します ... Kafka は、セグメントのローテーション時（デフォルトは 1 GB）や再起動前にはメッセージをディスクにフラッシュしますが、それ以外の場合は Linux のページキャッシュに依存します ... この考え方の背景にあるのは、別々のラックまたはアベイラビリティゾーンにデータのコピーを持つ 3 台のマシンを利用する方が、リーダーのディスクにメッセージを書き込むよりも安全であるという点です。

ここには 3 つの主張が含まれており、`./src/kafka/replication-lab.sh durability` はそれらを一つずつ検証していきます。

### 確認（acknowledgement）が取れたからといって、ディスクに書き込まれたとは限りません

推測するのではなく、ブローカーから読み戻します：

```text
broker 1  log.flush.interval.messages = 9223372036854775807
          log.flush.interval.ms       = null
          log.segment.bytes           = 1073741824
          broker.rack                 = zone-a
PASS  nothing forces a flush by message count: the default is Long.MAX_VALUE, which is never
PASS  and nothing forces one on a timer either: log.flush.interval.ms is unset
```

`9223372036854775807` は `Long.MAX_VALUE` です。これは大量のメッセージを意味するのではなく、*決して*（そのような状態にはならない）という意味であり、時間ベースの設定も全く行われていません。したがって、確認（acknowledge）されたレコードは、すべてのインシンク・レプリカ（in-sync replica）のページキャッシュには存在しますが、特定の誰かのディスクに書き込まれているわけではありません。これは、セグメントが 1 GiB でローテーションするか、ブローカーが正常にシャットダウンするか、あるいは Linux が書き込み処理を行うまで続く状態です。

### プロセスを強制終了してもデータは失われません

このラボでは、RF=3 のトピックと RF=1 のトピックに対して、30件の確認済み（acknowledged）レコードを書き込みます。その後、ランナーが RF=3 のリーダーに対して `SIGKILL` を送ります。シャットダウンフックも実行されず、フラッシュも行われず、何かを書き込む猶予もありません。

```text
== after SIGKILL of the leader: the process died, its disk did not ==
  repl-lab.durable-rf3     acked 30   readable now 30
  repl-lab.durable-rf1     acked 30   readable now 30
PASS  RF=3: every acknowledged record is still readable (30/30)
PASS  RF=1: still readable too (30/30) -- the process died, its disk did not
```

驚くべきことに、**RF=1** のトピックさえも無事でした。ここが深く理解すべきポイントです。ページキャッシュはプロセスではなくカーネルに属しているため、ブローカーがいかに激しく停止したとしても、フラッシュされていない書き込みが失われることはありません。データが失われるには、*カーネル* 自体が停止する必要があります。つまり、停電、カーネルパニック、あるいはインスタンスそのものが消失する場合です。だからこそ、「fsync されていない」という言葉は、一見するよりもずっと影響力の弱い状態なのです。

### 実際にコストが発生するのは、レプリカを破壊することです

その後、ランナーはそのブローカーのパーティションディレクトリを削除してから再起動します。これは、他の全員から見れば、そのマシンのディスクが失われた状態と同じです。

```text
== after destroying broker 3's copy: RF=3 had two more, RF=1 had none ==
  repl-lab.durable-rf3     acked 30   readable now 30
  repl-lab.durable-rf1     acked 30   readable now 20
PASS  RF=3: every acknowledged record is still readable (30/30)
PASS  RF=1: 10 of 30 acknowledged records are gone for good -- the partitions
      that lived on that broker had no second copy
```

**RF=3 の場合は何も失われませんが、RF=1 の場合はそのマシンが保持していたパーティションが正確に失われます。**
30個中10個が失われるのであって、30個中30個が失われるわけではありません。なぜなら、トピックの6つのパーティションは3つのブローカーに分散されており、1つのブローカー分だけが破壊されたからです。損失は、そのトピックがそこにどれだけ存在していたかに比例します。

この一連の流れが、本章の議論の核心です。リーダーでの `fsync` は、RF=1 のレコードを救うことはできませんでした。なぜなら、`fsync` された先のディスク自体が破壊されたからです。あと2台のマシンがあれば救えたはずですし、実際に救えました。

> **これが証明していないこと。** これらのブローカーはカーネルと物理ホストを共有しているため、書き込みの未フラッシュ状態を露呈させるような障害（ページキャッシュを含むカーネルの喪失）は、単一のマシンでは再現できない障害そのものです。同様に、ラック配置も形式的なものです。`broker.rack` は `zone-a/b/c` に設定され、それに応じてレプリカが分散されていますが、それらは1つのボックス上のコンテナに過ぎません。このテストはメカニズムと計算式を示すものであり、分離（セパレーション）は実際にどこで実行するかという特性に依存します。

## 実践的な選択

この表は可用性と耐久性に関する回答です。意思決定における他の2つの要素は表には含まれていませんが、述べておく価値があります。

| 入力項目 | スケーリング方法 | 確認方法 |
| --- | --- | --- |
| ディスク | RFに比例して線形に増加 — RF=3 の場合はすべてのデータのコピーが3つ作成されます | `./src/kafka/kafka-admin.sh` および `kafka-log-dirs.sh` |
| ブローカー間トラフィック | レプリカが追加されるごとに、パーティション全体がフェッチされます | chaos ブランチ上の `test/kafka-bench/run-bench.sh` |
| 書き込みレイテンシ | `acks=all` は ISR (in-sync set) を待機するため、遅いレプリカの影響を受けます | `PARAMETER-MAP-TESTS.md` 内の `acks` 行 |

そして、数値ではない設定があります。`unclean.leader.election.enable=false` です。このラボおよびデモのブローカーではこの設定を行っています。これにより、ISR（in-sync replica）が存在しないパーティションは、データの遅延しているレプリカを選出するのではなく、オフラインのまま維持されます。この設定を有効にすると、「拒否される」セルが「受け入れられるが、一部の確認済みレコードが消失する」状態へと変わります。これは、どちらの障害を許容するかという選択の問題であるため、表では示すことができないトレードオフなのです。

## 実行方法

このプロセスは3つのフェーズで構成され、各フェーズで1つのプロセスが実行されます。`REPLICATION_LAB_BROKERS_DOWN` によって、スクリプトが停止させたブローカーの数が通知されます。各フェーズは、最終的なフェーズがマトリックスを出力できるように、その行を共有ファイルに追記していきます。ランナーは*最後の*ブローカーから順に停止させます。これは、ブローカー1がブートストラップアドレスであり、これを停止させると、トピックがレプリカを失ったことではなく、クライアントがエントリーポイントを失ったことを測定することになってしまうためです。

書き込みには、意図的に `acks=all` を使用しています。`acks=1` では、レプリカの数や同期状態に関わらずリーダーが単独で応答を返すため、この演習自体が意味をなさなくなり、テーブルのすべての行が "writes OK" と表示されてしまいます。

| 変数 | デフォルト値 | 変更内容 |
| --- | --- | --- |
| `REPLICATION_LAB_PARTITIONS` | `6` | トピックあたりのパーティション数 — 上記の「partial」に関する注記を参照してください |
| `REPLICATION_LAB_RECORDS` | `30` | 各フェーズで試行するレコード数 |
| `REPLICATION_LAB_WRITE_TIMEOUT_MS` | `15000` | 書き込み拒否が発生してから応答が返ってくるまでの時間 |
| `REPLICATION_LAB_PREFIX` | `repl-lab.` | ラボのトピック名前空間 |
| `REPLICATION_LAB_STATE_DIR` | `./.replication-lab` | 各フェーズの結果が蓄積されるディレクトリ |

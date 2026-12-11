<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->

# コミットとオフセット — 第4章、実行可能な形式へ

第4章では、コンシューマーが何を、どのようにコミットするのかについて説明されています。その内容は、単に信じるのではなく検証できるほど具体的なものです。具体的には、コミットが保存するオフセットは「次に読み込むべき」オフセットであること、自動コミットでは「処理済みだが未コミット」な作業が発生する時間差が生じ、さらに「実際には行われなかった」作業をコミットしてしまう可能性があること、`commitSync` はブロッキングが発生し `commitAsync` は発生しないこと、そしてリトライされた `commitAsync` によってコンシューマーグループが逆方向に進んでしまう可能性があること、などが挙げられます。

これらは、スレッドモデルを除いたコンシューマーのラボにおける6つのシナリオです。これらはラボのイメージとオーバーレイを共有していますが、それ以外は共通していません。各シナリオは独自の1パーティションのトピックを持ち、実行ごとに新しいコンシューマーグループが作成され、デモのデータとは一切接触しません。

```sh
$COMPOSE -f compose.kafka-consumer.yaml up -d
./src/kafka/consumer-lab.sh commits              # all six
./src/kafka/consumer-lab.sh commits backwards    # or one
make run-kafka-commits-lab                       # all six, from the Makefile
```

以下の数値はすべて、単一のブローカーに対して実行した結果からコピーしたものです。

**あえて1パーティションにしています。** オフセットはパーティションごとに管理されるため、1つにすることでメカニズム全体を把握しやすくしています。また、ここで表示されるオフセットはレコード番号でもあるため、出力結果が読みやすくなります。

## 6つのシナリオ

| シナリオ | 解答する問い |
| --- | --- |
| `offset` | コミットが実際に保存する数値は何か |
| `autocommit` | 自動コミットによって、完了した作業のうちどれくらいが未コミットのまま残るか |
| `earlycommit` | 自動コミットが、実際には発生していない作業をどのように承認してしまうのか |
| `cost` | `commitSync` がポーリングループに与えるコストのうち、`commitAsync` には存在しないものは何か |
| `backwards` | 失敗した `commitAsync` をリトライしてはいけないのはなぜか |
| `specific` | バッチの途中でコミットすること、および見落としがちな `+1` について |

### offset — コミットが保存するのは「停止した場所」ではなく「再開する場所」です

10件のレコードを最後まで読み込み、その後 `commitSync()` を実行した場合：

```text
  last record read           : offset 321
  consumer.position()        : 322
  consumer.committed()       : 322
  end of the partition       : 322
```

コミットされた値は、最後に読み込んだレコードの次である **322** でした。これこそが定義そのものです。コミットされたオフセットは「再開ポイント」であるため、前のコンシューマーが処理した最後のレコードではなく、次のコンシューマーに渡されるべき「最初のレコード」を指します。`position()` もこれと一致します。なぜなら、position もまた「次にフェッチするもの」を指しているからです。

これは、手動でコミットを行うまでは単なる細かな仕様のように思えるかもしれません。下の `specific` シナリオはそのようなケースについて説明していますが、その際、この「1の差」が、再起動のたびにレコードを再処理してしまうのか、それとも1件スキップしてしまうのかという決定的な違いを生みます。

### autocommit — その計測されるウィンドウ

`enable.auto.commit` は、レコードの処理が完了した瞬間にコミットするわけではありません。`poll()` の内部で、最大でも `auto.commit.interval.ms` ごとに 1 回コミットされます。この 2 つのティック（実行タイミング）の間、アプリケーションはコンシューマーグループがまだ把握していないレコードの処理を完了させてしまいます。

例えば、1 レコード 100ms かかる 80 個のレコードがあり、1 回の `poll()` で 10 個ずつ処理し、デフォルトの 5 秒間隔で設定されているとします。ここで `Runtime.halt()` によって JVM が強制終了された場合、シャットダウンフックも実行されず、最終的なコミットも行われません。これはコーディネーターから見ればクラッシュと同じ状態です。

```text
      1.1s  processed through   331   committed   322   at risk  10
      2.1s  processed through   341   committed   322   at risk  20
      3.1s  processed through   351   committed   322   at risk  30
      4.1s  processed through   361   committed   322   at risk  40
      5.1s  processed through   371   committed   322   at risk  50
      6.2s  processed through   381   committed   372   at risk  10
      7.2s  processed through   391   committed   372   at risk  20
      8.2s  processed through   401   committed   372   at risk  30
```

「at risk（リスクあり）」の列が、そのウィンドウを表しています。5 秒間で **50 レコード**まで上昇し、インターバルが実行されると 10 に減少、そして再び上昇します。グループ内の次のコンシューマーが、その代償を支払うことになります。

```text
  processed before the crash : 80 records
  committed offset           : 372
  redelivered to the next    : 30 records
  of those, already processed: 30
```

**30 個のレコードが 2 回処理されました。** これは偶然ではなく、前回のティック以降に完了した作業そのものです。オートコミットが間違っているわけではありません。それは「上限」なのです。再実行される作業は、最大でも 1 インターバル分に抑えられます。ウィンドウを小さくしたい場合はインターバルを短縮するか、あるいは自身でコミットを行ってウィンドウを閉じましょう。

### earlycommit — 重複ではない「失敗」

同じメカニズムにはもう一つの側面があり、それがデータの消失を招きます。`poll()` 内で行われるコミットは、アプリケーションが処理を完了した内容ではなく、*前回の* `poll()` が返した内容をコミットしてしまいます。バッチを非同期処理に渡した状態で再度 `poll()` を呼び出すと、オフセットはまだ完了していない作業を飛び越えて進んでしまいます。

50件のレコードが届き、そのうち5件の処理が完了した状態で、ループが再度 `poll()` を呼び出した場合：

```text
  first poll returned 50 records
  finished 5 of them, then polled again
  committed offset is now 452
```

```text
  processed before the crash : 5 records
  committed offset           : 452
  never processed, never to  : 45 records
    offsets 407, 408, 409 ...
```

**45件のレコードが、処理されないままコミットされました。** このコンシューマーグループ内のどのコンシューマーにも、これらのレコードが渡されることはありません。なぜなら、グループ側から見れば、それらはすでに完了したものとみなされるからです。重複であれば、処理を冪等（idempotent）に設計することで対処できます。しかし、グループが完了済みとしてマークしたにもかかわらず、誰も処理を行わなかったレコードは消失し、どこからもその事象は報告されません。

これが、ラボの `naive-pool` スレッディングモデルが持つ構造であり、あえてこのモデルが存在する理由でもあります。このモデルは高速で、`poll` の期限を一度も逃すことはありませんが、まさにこのように「間違っている」のです。

### cost — ループが支払うコスト

```text
                                                            in commit   loop total
  commitSync each iteration                                   240.7ms      506.7ms
  commitAsync each iteration, commitSync once at the end       61.3ms      271.8ms
```

poll してから commit する処理を 200 回繰り返しました。最初の列は、ループが commit 呼び出しの *内部* で費やした時間です。これはアプリケーションが他の用途に一切使えない部分です：**61ms に対して 241ms** となり、毎回ラウンドトリップが発生しているのに対し、全く発生しない場合と比較しています。実行ごとに比率は 4 倍から 5 倍の間になります。そのため、このシナリオでは「数パーセントの差」ではなく「数倍の差」であると報告し、断定しています。今回の実行結果の数値を固定してしまうと、正直な再実行の結果がレグレッション（退行）のように見えてしまうからです。

したがって、この章で推奨しているパターンは、数値が示唆する通りです。ループ内では `commitAsync` を使用します（次の commit がどうせオフセットを先に進めてくれるため）。そして、最後に一度だけ `commitSync` を呼び出します（次の commit が存在せず、最後の位置を確実に保存する必要があるためです）。

> **この測定の最初のバージョンは間違っていました**。しかし、その間違いには覚えておくべき価値があります。当初は、`poll()` を挟まずに 200 回の `commitAsync()` を連続して実行して時間を計測しており、その結果 `commitSync()` とほぼ変わらないほど遅いという結果が出ました。これは事実ですが、本質的な問題ではありません。poll がないため、リクエストがコーディネーターへの接続でキューに溜まり、各呼び出しが直前の呼び出しの完了を待ってしまうからです。この章が主張しているのは、poll を行うループについてです。それ以外のものを計測しても、それはハーネスを計測しているに過ぎません。

### backwards — 非同期コミットの失敗時にリトライしてはいけない理由

コミットは、安全に繰り返すことができる「承認」ではありません。ブローカーは、受け取った中で「最大の」オフセットではなく、「最後に」受け取ったコミットを保存します。そのため、古いオフセットを持つ遅延したコミットが、最終的な結果として採用されてしまいます。

```text
  committed 533  -- the one whose callback will report failure
  committed 583 -- processing moved on meanwhile
  committed 533  -- the retry, sent because the callback said so

  committed offset now : 533
  the next consumer re-reads : 50 records
```

**グループのオフセットが50レコード分、戻ってしまいました。** これが、この章のルールに潜む危険性です。推奨されるパターンにリトライが含まれていない理由もここにあります。失敗した `commitAsync` をリトライする必要はありません。なぜなら、ループ内の次のコミットがより大きなオフセットを保持しており、いずれにせよ前のコミットを上書きするからです。

> **ここでの失敗は、意図的に作り出されたものです。** コミットを意図的に失敗させることはできないため、このシナリオでは、単純なリトライを行った場合に送信されるであろう3つのコミットを、その送信順序通りに送っています。ここで測定しているのは、重要かつ見落としがちな部分、すなわち「ブローカーが古いコミットを受け入れてしまい、グループのオフセットが戻ってしまう」という現象です。これらのコミットは同期的に行われているため、ネットワーク上での送信順序に疑いの余地はありません。非同期コミットも同じ接続を同じ順序で通過しますが、だからこそ、リトライされたコミットが最後に到着してしまうのです。

### specific — バッチの途中でコミットすること、そして「+1」について

`commitSync(Map)` は指定したオフセットをコミットします。これは、バッチが十分に大きく、すべてをやり直すと負荷がかかりすぎる場合に必要となる機能です。マップの値は再開ポイントとなるため、常にレコードのオフセットに **1 を加えたもの** になります。この「+1」を忘れると、たった一文字のミスが、永続的な不具合を引き起こすバグとなります。

```text
  processed through 120, committed offset + 1 -> next consumer starts at 121
  processed through 140, committed offset     -> next consumer starts at 140
```

レコード自身のオフセットをコミットしてしまうと、最後に処理したレコードが再び次のコンシューマーに渡されてしまいます。これは一度きりではなく、再起動のたびに、永遠に繰り返されます。なぜなら、コミットの内容が「140から再開」となっており、140はすでに処理済みだからです。

## 本章の対象外となる内容

本章ではコミットに関する内容を扱います。リバランスに関する内容は、隣のセクションを参照してください。
`ConsumerRebalanceListener`（パーティションの所有権が移った際に再実行されないよう、リボーク時にコミットを行う仕組み）は、[MULTI-THREADED-CONSUMER.md](MULTI-THREADED-CONSUMER.md) の `multi-threaded` モデルで説明しています。また、リバランスのタイミングについては `test/kafka-rebalance/run-rebalance-test.sh` を参照してください。

`__consumer_offsets` 自体についても、ここでは扱っていません。これはグループ、トピック、パーティションをキーとするコンパクション済みのトピックです。コミットによって実際に書き込まれるレコードを確認したい場合は、[README.md](README.md#operating-the-topics) に記載されている、適切なフォーマッタを使用して内容をダンプする `kafka-console-consumer.sh` の実行方法を参照してください。

## 設定

| 変数 | デフォルト値 | 変更内容 |
| --- | --- | --- |
| `CONSUMER_LAB_COMMITS_TOPIC` | `consumer-lab.commits` | シナリオ専用のトピック — 1パーティション |
| `CONSUMER_LAB_COMMITS_INTERVAL_MS` | `5000` | `autocommit` 用の `auto.commit.interval.ms`。ウィンドウはこの値に応じてスケールします |
| `CONSUMER_LAB_COMMITS_RECORDS` | `80` | `autocommit` および `earlycommit` 用にシードされるレコード数 |
| `CONSUMER_LAB_COMMITS_WORK_MS` | `100` | 1レコードの処理にかかる時間 |
| `CONSUMER_LAB_COMMITS_BATCHES` | `200` | `cost` によって制御される、poll 後の commit イテレーション回数 |
| `CONSUMER_LAB_COMMITS_RUN` | 実行ごと | シナリオの crash フェーズとその check フェーズを紐付けます |

2つのシナリオでは、後片付けをせずに終了するコンシューマーが必要です。なぜなら、クリーンな `close()` を行うとコミットされてしまい、確認すべきものが何もなくなってしまうからです。そのため、シャットダウンフックを実行せずに JVM を終了させる `Runtime.halt()` を使用します。これにより、シナリオは `crash` の後に `check` を行うという、2つのコンテナパスとして実行されます。`consumer-lab.sh` は両方を実行します。check フェーズでは、クラッシュしたフェーズが終了前に `consumer-lab.processed` に書き込んだレコードを読み取ることで、クラッシュしたフェーズがどこまで処理を完了できたかを確認します。

各実行ごとに独自のコンシューマーグループが作成されるため、再実行時に前回の実行結果を読み取ることはありません。ただし、ブローカーには蓄積されるため、`./src/kafka/consumer-lab.sh reset` を実行してトピックと一緒に削除してください。

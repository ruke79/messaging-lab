<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->
<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# ストリーム処理ラボ

> このドキュメントは [STREAM-PROCESSING-LAB.md](STREAM-PROCESSING-LAB.md)（英語原文）の
> 日本語翻訳版です。コマンド、設定値、ログ・メトリクスの出力は原文のまま残し、説明
> 文とコードブロック内のコメントのみを翻訳しています。原文が更新された場合は、このドキュメントも
> 同時に更新する必要があります。

*Mastering Kafka Streams and ksqlDB* (Mitch Seymour, O'Reilly) の第2〜12章を、仮想の
データセットではなく、デモ自身の `orders` トピック上で直接実習したドキュメントです。

本は2つのパートに分かれているため、実習も2つに分かれます：

| パート | 章 | 場所 | インターフェース |
| --- | --- | --- | --- |
| Kafka Streams | 2~7 | [`streams-lab/`](streams-lab/) | Kotlin, 章ごとにトポロジーが1つ |
| ksqlDB | 8~12 | [`ksqldb-lab/`](ksqldb-lab/) | SQL |

どちらも同じトピックを読み込みます。これは意図的なものです。ksqlDBは実質的にSQLインターフェースを被せたKafka Streamsアプリケーションであり、同じデータに対して両方の方式を並行して動かしてみることは、両者の違いがエンジンではなくインターフェースにあることを確認する最も明確な方法だからです。

このうち、デモの一部は含まれていません。両方のパートとも `compose.kafka-secure.yaml` や
`compose.kafka-mirror.yaml` といった形式の opt-in compose オーバーレイであり、
起動しない限り、デモのどのサービスも変更されません。

## 目次

* [はじめに](#はじめに)
* [Kafka Streams編](#kafka-streams編第2章第7章)
* [ksqlDB編](#ksqldb編第811章)
* [テスト、モニタリング、およびデプロイ](#テストモニタリングおよびデプロイ第12章)
* [本書とKafka 4.xの相違点](#書籍とkafka-4x-の相違点)
* [トラブルシューティング](#トラブルシューティング)

## はじめに

ラボには、デモの Kafka と注文を生成するものが必要です。つまり、フルプロファイルが必要です。リポジトリのルートで以下を実行してください：

```shell
# Kafka, checkout, 注文コンシューマー2つ、そして Streams ラブ
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml up -d

# ラブのトピック。明示的に作成します: デモのブローカーは
# auto.create.topics.enable=false で動作し、パーティション数も偶然決めた値ではありません。
./src/kafka/streams-lab.sh topics

# ジョインに必要なカタログと為替レート
./src/kafka/streams-lab.sh seed catalog

# 最初の演習
./src/kafka/streams-lab.sh run stateless
```

次に、ksqlDB の半分を追加します：

```shell
docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-streams.yaml -f compose.kafka-ksqldb.yaml up -d
./src/kafka/ksqldb-lab.sh all
./src/kafka/ksqldb-lab.sh cli
```

この手順に関して、実際にデバッグに時間を取られた点が2つあります。

**ksqlDB は `orders` ではなく `orders.enriched` を読み取ります。** デモの `orders` トピックは Schema Registry を使用していない protobuf ですが、ksqlDB が protobuf を読み取るにはレジストリが必要です。Streams の半分が protobuf をデコードし、ksqlDB に JSON として渡します。この制約は、隠すよりも知っておく価値があります。実際の現場で ksqlDB に Schema Registry が併用される最も一般的な理由がまさにこれです。

**参照データ → クエリ → トラフィック の順序を守る必要があります。** すでに履歴が蓄積されているトピックに対して、新しくストリーム・テーブル結合を適用すると、テーブルがロードされている間にストリームがフルスピードで読み取られてしまいます。その結果、自身のテーブル行よりも先に到着したすべてのレコードが、空の状態のテーブルと結合されてしまいます。このラボでは、トピックにすでに 129 件のラインアイテムがある状態でクエリを作成し、測定した値は以下の通りです：

| | 結合数 |
| --- | --- |
| `INNER JOIN currency_rates`、既存の履歴に対してクエリを作成 | 129 件中 3 件 |
| 同条件で、`max.task.idle.ms=10s` (現在オーバーレイが設定している値) | 129 件中 24 件 |
| 同条件で、クエリの後に到着したトラフィック | 42 件中 42 件 |

カタログとの `LEFT JOIN` では、失敗する代わりに同じ競合状態が静かに隠蔽されました。129 件中 126 件がエラーなしで `unknown product` として出力されました。例外が発生するのではなく、*数値*が間違ってしまうという点は、一度あえて経験してみる価値があります。

解決策は設定ではなく、作業順序です。コレクションと継続的クエリを先に作成し、その後にトラフィックを送信してください。どうしても蓄積された履歴に対して実行しなければならない場合は、派生ストリームを削除し、テーブルがウォームアップされた後に再作成する覚悟が必要です。

## Kafka Streams編（第2章〜第7章）

各章に一つずつ用意された、以下の6つの実習から名前で選択してください：

```shell
./src/kafka/streams-lab.sh run <topology|stateless|stateful|windows|state|processor>
```

各実習は、示したい内容を出力し、自身のトポロジーの説明を出力した後に、
レコードの読み込みを開始します。その説明こそが実習そのものです。サブトポロジー、リパーティション・トピック、
ステートストアのすべてがその中に表示されるため、演算子（operator）のコストを実際に支払う前に
内容を確認することができます。

### Chapter 2 — Kafka Streams を始める

**本書の内容について。** Kafka Streams はクラスターではなくライブラリです。依存関係を追加することで、アプリケーション自体がデプロイ単位となります。これが、事前に処理クラスターを必要とする Flink や Spark Streaming との決定的な違いです。マイクロバッチではなくレコードを一つずつ処理し、ストリーミングのみを目的としています。Lambda アーキテクチャではなく Kappa アーキテクチャです。

プログラムは **トポロジー** です。source、stream、sink プロセッサで構成される有向非巡回グラフ (DAG) です。トポロジーが新しいソーストピックを読み込むたびに **サブトポロジー** に分割され、サブトポロジー間ではメモリではなく Kafka を通じてのみデータをやり取りします。並列性の単位は **タスク** であり、タスク数は `max(ソーストピックのパーティション数)` によって決まります。スレッド (`num.stream.threads`) は、それらのタスクがどのように分配されるかを決定するだけで、タスクの数自体を変えることは決してありません。処理は深さ優先で行われます。一つのレコードがサブトポロジー全体を通過した後に、ようやく次のレコードが投入されます。

その上に 2 つの API があります。関数型で簡潔な **DSL** と、冗長ですが完全な **Processor API** です。そして、トピックをモデリングする 2 つの方法があります。すべてのレコードが事実として扱われる **stream** (挿入) と、キーごとに最新の値のみが残る **table** (更新) です。これらは同じログを見る 2 つの観点であり、これが stream/table duality です。`KStream`、`KTable`、`GlobalKTable` は、DSL においてこの概念を使用するためのものです。

**実習。** `run topology` は、同じデータフローを API ごとに 2 回作成します。

```shell
./src/kafka/streams-lab.sh run topology                       # DSL バージョン
STREAMS_LAB_API=processor ./src/kafka/streams-lab.sh run topology
```

出力された説明を確認してください。DSL バージョンは **サブトポロジーが 3 つ** になっています。これは、`orders` を読み込み、自身が書き込んだ 2 つのトピックを再び読み込むためです。次に、パーティション数よりもスレッド数を多く設定して、余ったスレッドがアイドル状態になる様子を見てみましょう。

```shell
STREAMS_LAB_THREADS=6 ./src/kafka/streams-lab.sh run topology
```

パーティションが 3 つあるということは、タスクが 3 つあることを意味し、設定に関わらず有効なスレッドは 3 つまでということになります。

### Chapter 3 — Stateless Processing

**本書の内容。** Stateless オペレータは、他のレコードに関する記憶を持たず、一つずつ処理を行います：`filter`、`filterNot`、`map`、`mapValues`、`flatMap`、`flatMapValues`、`selectKey`、`branch`、`merge`、`foreach`、`peek`、`to`。状態ストアも、チェンジログも、障害後に復旧するものもありません。

実際には、2つの要素がこの章の主役となります。第一に、**serde** です。Kafka Streams はすべてのキーと値を読み書きする方法を知っている必要があり、トポロジの正確性は完全にこれに依存しています。また、デシリアライズの失敗は、こうしたアプリケーションが停止する最も一般的な原因です。`default.deserialization.exception.handler` によって、不正なレコードがアプリケーションを停止させるか (`LogAndFail`、デフォルト値)、スキップするか (`LogAndContinue`) が決定されます。第二に、**キーを変更するオペレータ** です。`selectKey`、`map`、`flatMap` はキーを変更できますが、これはストリームをリパーティションの対象としてマークすることを意味します。リパーティションとは、新しい Kafka トピックを経由する完全なプロセスです。

**実習。** `run stateless` は、一つの注文をラインアイテムごとに一つのレコードへと変換し、商品 ID でキーを再割り当てし、高価なものを別途抽出します。

```shell
./src/kafka/streams-lab.sh run stateless
./src/kafka/streams-lab.sh peek orders.enriched 5
./src/kafka/streams-lab.sh peek orders.alerts 5
./src/kafka/streams-lab.sh internal        # flatMapが作成したリパーティショントピック
```

次に、あえて壊してみます：

```shell
./src/kafka/streams-lab.sh seed poison     # OrderResultではないレコード
./src/kafka/streams-lab.sh logs
```

ラボはこれを耐え抜き、警告のみを残します。これは `LogAndContinue` を設定しているためです。`StatelessLab.configure` でその一行を削除すると、同じレコードがアプリケーション全体を停止させます。これがデフォルト値であり、決済パイプラインには正しいデフォルト値ですが、メトリクスパイプラインには誤ったデフォルト値となります。

### Chapter 4 — Stateful Processing

**本書の内容。** `join`, `count`, `reduce`, `aggregate` やそれらのウィンドウ版のようなステートフルなオペレータは、何かを記憶する必要があり、その記憶は**状態保存ストア**に格納されます。これは（ネットワーク越しではなく）同じプロセス内に組み込まれており、キーベースで、複数回のアクセスが可能で、チェンジログ・トピックを通じて障害に耐性を持っています。デフォルトは RocksDB ですが、必要に応じてインメモリにすることも可能です。

**ジョイン**には、3つのオペレータ（`join`, `leftJoin`, `outerJoin`）と4つのタイプがあります：
KStream-KStream（ウィンドウが必要、co-partitioning が必要）、KTable-KTable（co-partitioning が必要）、KStream-KTable（co-partitioning が必要）、KStream-GlobalKTable（co-partitioning は不要）。**Co-partitioning** とは、両方のデータが同じフィールドを使用し、同じパーティショナーを使用し、*さらにパーティション数まで同じ*ようにキー付けされていることを意味します。最後の条件は開始時にチェックされ、違反している場合は例外がスローされます。`GlobalKTable` はテーブル全体をすべてのインスタンスにレプリカとして保持することでこれらすべてを回避するため、小さくて概ね静的なデータにのみ使用されます。

**インタラクティブ・クエリ**は、状態保存ストアを読み取れるように公開する機能です。これにより、Kafka Streams アプリケーションは単なるパイプラインではなく、クエリ可能なマイクロサービスになります。

**実習。** `run stateful` は、ラインアイテムをカタログ（KTable）と為替レート（GlobalKTable）にジョインした後、商品ごとの累積合計を保持します。

```shell
./src/kafka/streams-lab.sh run stateful
./src/kafka/streams-lab.sh query store/revenue-by-product
./src/kafka/streams-lab.sh query store/revenue-by-product/OLJCESPC7Z
./src/kafka/streams-lab.sh query instances
```

あえて co-partitioning の失敗を引き起こしてみてください。この章で唯一発生する派手なエラーなので、後で確認できるように一度見ておく価値があります：

```shell
./src/kafka/kafka-admin.sh delete products    # または: kafka-topics --delete
# 誤ったパーティション数で再生成
docker run --rm --network <net> apache/kafka:4.3.1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --create --topic products --partitions 1 \
    --replication-factor 1 --config cleanup.policy=compact
./src/kafka/streams-lab.sh run stateful
```

2つのトピック名を指定すると、開始時に co-partitioning エラーで失敗します。
`streams-lab.sh topics` と `seed catalog` を使って元の状態に戻してください。

より静かな失敗はテストの中にあります：`StatefulLabTest` は、カタログに存在しない商品のラインアイテムが単に*消えてしまう*と断言しています。これはジョインが inner join であるためです。何も失敗せず、ログにも何も残らず、数値だけが合わなくなります。テーブルがストリームよりも遅れる可能性がある状況では、`leftJoin` の方がより安全なデフォルト値となります。

### Chapter 5 — Windows and Time

**本書の内容について。** 時間は基盤です。**イベント時間**はその事象が実際に発生した時点であり、**受信時間**はブローカーが受け取った時点、**処理時間**は皆さんのコードが確認した時点です。`TimestampExtractor` がトポロジーがどれを基準に動作するかを決定し、デフォルトではレコード自身のタイムスタンプを読み取ります。**ストリーム時間**は、これまでに確認したタイムスタンプの中で最も高い値であり、レコードが到着したときにのみ進みます。つまり、静かなストリームの時計は止まります。

ウィンドウのタイプは4つあります：**tumbling**（固定、重複なし、エポックに整列）、**hopping**（固定、重複あり、エポックに整列）、**session**（可変、キーごとの非アクティブ期間で定義）、**sliding**（2つのタイムスタンプの差で境界を決定 — ジョイン用であり、2.7からは集計にも使用可能）。**grace period** は、ウィンドウが遅れて到着したレコードをどれくらいまで受け入れるかを示すもので、期間を過ぎると破棄されます。**Suppression**（`Suppressed.untilWindowCloses`）は、ウィンドウの中間アップデート・ストリームを最終的な1つの結果に変換しますが、その代償としてレイテンシとメモリを消費します。

**実習。** `run windows` は、1つのストリームに対して3つのウィンドウ形式すべてを実行します。

```shell
./src/kafka/streams-lab.sh seed payments            # ジョインの反対側
./src/kafka/streams-lab.sh run windows
./src/kafka/streams-lab.sh query window/revenue-by-minute/OLJCESPC7Z
./src/kafka/streams-lab.sh peek orders.sessions 5
./src/kafka/streams-lab.sh peek orders.settled 5
```

次に、suppression を有効にして再度実行します：

```shell
STREAMS_LAB_SUPPRESS=true ./src/kafka/streams-lab.sh run windows
```

同じウィンドウが、これまでの複数件の代わりに1件のみを出力するようになります。そして、その後のレコードがストリーム時間を「ウィンドウの終了時刻 + grace period」より先に進めるまでは、何も出力しません。デモの注文フローが静かな状態であれば、最後のウィンドウは無期限に開いたままになります。これはバグではなく、この章で最も驚くべきポイントです。

### Chapter 6 — Advanced State Management

**本書の要点:** ステート（状態）はコストのかかる要素であり、**リバランス**はそのコストを支払わせる原因となります。ステートストアは**チェンジログ・トピック**(`<application.id>-<store>-changelog`)によって支えられており、データの紛失後にストアを再構築する際にリプレイされます。
`Materialized.withLoggingEnabled(configs)` がそのトピックの設定を行う箇所であり、一度作成するとその API で変更することはできません。**Standby replica**(`num.standby.replicas`) は、ウォームなレプリカを維持することで、フェイルオーバー時にチェンジログをリプレイしなくて済むようにします。Kafka Streams はすでに **sticky assignor** を使用してタスクを以前の所有者に返却する仕組みを持っており、2.4 からは **incremental cooperative rebalancing** によって、正常なインスタンスがリバランス中に自身のタスクを手放さないようになっています。**Static membership**(`group.instance.id` と、より長い `session.timeout.ms`) は、ローリング再起動によってリバランスが発生するのを完全に防ぎます。

サイズを制御することも重要です。**tombstone**(null 値) はキーを削除し、ウィンドウストアには**保持期間**があり、積極的な **compaction** 設定はリプレイすべき量を減らしてくれます。**レコードキャッシュ**(`statestore.cache.max.bytes`, `commit.interval.ms`) は、同じキーに対するアップデートを、チェンジログやダウンストリームに到達する前に集約（重複排除）します。これにより、書き込み回数は減りますが、遅延は増加します。

**実習.** `run state` は、これらすべてを包含したシンプルなトポロジーです。

```shell
./src/kafka/streams-lab.sh run state
./src/kafka/streams-lab.sh internal              # 作成されたチェンジログトピック
./src/kafka/streams-lab.sh seed tombstone HQTGWGPNH4
```

tombstone の行は空行ではなく、削除としてログに記録されます。

キャッシュを無効にして、その動作を直接確認してみましょう：

```shell
STREAMS_LAB_CACHE_BYTES=0 STREAMS_LAB_COMMIT_MS=1000 ./src/kafka/streams-lab.sh run state
```

同じ集計処理ですが、出力ははるかに多くなります。コミット間隔ごとに最後の値ひとつだけではなく、すべての中間アップデートが出力されるためです。

ローカルステートを削除して、復旧の様子を確認してみましょう：

```shell
./src/kafka/streams-lab.sh reset state
./src/kafka/streams-lab.sh run state             # リカバリリスナーがreplayを報告
```

### Chapter 7 — Processor API

**本書の要点。** Processor APIはDSLがコンパイルされる対象であり、以下のいずれかが必要な場合に、低レイヤーのAPIへと降りる価値があります。レコードごとではなく**スケジュールに従って**実行される関数、**レコードのメタデータ**（トピック、パーティション、オフセット、ヘッダー）、または**ステートストアへの直接アクセス**です。`context.schedule`は`PunctuationType`を受け取ります。`STREAM_TIME`はストリームの時計に従って動作し、ストリームが停止すると一緒に停止しますが、`WALL_CLOCK_TIME`はシステム時計に従って動作し、ストリームの状態に関わらず動作し続けます。これら2つは、`process`および`processValues`を通じてDSLと組み合わせて使用されます。

**実習。** `run processor`は、`Processor`を使用して同じ累積和を保持しながら、2つのpunctuatorの両方をスケジュールします。

```shell
./src/kafka/streams-lab.sh run processor
./src/kafka/streams-lab.sh peek orders.stats 5
```

注文フローを停止し（`docker compose stop load-generator`）、様子を見てみましょう。wall-clockのスナップショットは送られ続けますが、stream-time側は停止します。これは、第5章で静かなストリームの上にウィンドウを開き続けていたものと同じメカニズムを、直接確認することになります。

## ksqlDB編（第8〜11章）

```shell
./src/kafka/ksqldb-lab.sh run 01-collections.sql
./src/kafka/ksqldb-lab.sh run 02-enrichment.sql
./src/kafka/ksqldb-lab.sh run 03-aggregations.sql
./src/kafka/ksqldb-lab.sh run 04-connect.sql
./src/kafka/ksqldb-lab.sh cli              # その後 05-queries.sql を貼り付け
```

### Chapter 8 — ksqlDB をはじめよう

**本書の内容について。** ksqlDB は、SQL エンジンと REST サービスを備えた Kafka Streams アプリケーションであり、オプションで Kafka Connect との連携が可能です。データベースと似ている点（DDL と DML、スキーマ、materialized view、ネットワークサービス、組み込み関数など）もありますが、重要な点で異なります。ストレージは Kafka であり、レプリケーションも Kafka の仕組みを利用し、一貫性は eventual であり、クエリの種類が一つではなく二種類あります。デプロイメントには、**interactive**（クライアントが REST で statement を送信し、すべての statement が command トピックに入って全サーバーで実行される方式）または **headless**（サーバーが `queries.file` にあるクエリのみを実行し、REST API は新しいリクエストを受け付けない方式）のいずれかがあります。

**実習。** `01-collections.sql` ではコレクションの宣言のみを行います。`DESCRIBE orders_enriched` を読み、`KEY` カラムに注目してください。レコードキーに名前を付けることが、次のファイルのジョインを可能にします。`SHOW STREAMS` と `SHOW TABLES` は、第2章で学んだ `KStream` と `KTable` の違いを SQL の形式で示しています。

### Chapter 9 — ksqlDB によるデータ統合

**本書の内容。** Connect は、**コネクター**（source または sink）、**タスク**、**ワーカー**、**コンバーター**を通じて、Kafka と外部システムの間でデータを移動させます。ksqlDB はこれを **external** モード（個別の Connect クラスター）または **embedded** モード（ksqlDB サーバー内のワーカー）で動作させることができます。embedded の方がシンプルですが、運命を共にすることになります。つまり、コネクターの障害が SQL エンジンまで引きずり下ろしてしまうのです。**コンバーター**は Kafka レコードをコネクターが理解できる行に変換するものであり、ここでスキーマ形式が分かれます。Avro、Protobuf、JSON-with-schema はすべて Schema Registry が必要ですが、純粋な JSON と `Kafka*` コンバーターは不要です。

**実習。** `04-connect.sql` は、`ksqldb-lab/connect.properties` に設定された embedded ワーカーを使用して、`orders.usd` 上にファイルシンクを作成します。

```shell
./src/kafka/ksqldb-lab.sh plugins      # ksqlDB イメージにはコネクタが全くありません
docker compose ... up -d --force-recreate ksqldb-server
./src/kafka/ksqldb-lab.sh run 04-connect.sql
./src/kafka/ksqldb-lab.sh sink
```

ファイルシンクを使用する理由は、このデモで確実に利用できる外部システムがファイルのみだからです。JDBC や Elasticsearch コネクターも、クラス名と接続プロパティが異なるだけで、設定方法は同じです。

学習の過程で、あえて経験しておく価値のある 3 つの失敗例を紹介します。これらはすべて、静かに発生します：

* ksqlDB イメージには **コネクタープラグインが一つも含まれていません**。Connect 自体のテスト用ダミーのみが存在します。`CREATE SINK CONNECTOR` を実行すると "Failed to find any class that implements Connector" というエラーで失敗し、それらのダミーがリストアップされますが、まるでクラス名のタイポのように見えます。
* **はるかに新しい Connect API でビルドされた** プラグイン jar は、スキャナーが何のログも出さずに単に無視します。その結果、コネクターが存在しない状態のままになります。そのため、`plugins` はデモの 4.3.1 ではなく Kafka 3.7 からコネクターを取得します。これは ksqlDB 0.29 が Confluent 7.5 の Connect を内蔵しているためです。
* **タスク** を開始できないコネクターも、依然として `RUNNING` と表示されます。シンクを使用者が利用できないパスに指している場合、`SHOW CONNECTORS` は RUNNING と表示しますが、`DESCRIBE CONNECTOR` は `0/0 tasks` と共に実際のエラーを表示します。コネクターとそのタスクは状態が別々であり、データが実際に動いているかどうかは、後者の状態のみが教えてくれます。

### Chapter 10 — ksqlDB によるストリーム処理の基本

**本書の内容。** コレクションは `CREATE STREAM` と `CREATE TABLE` によってトピック上に作成され、`WITH` 句には `KAFKA_TOPIC`、`VALUE_FORMAT`、`PARTITIONS`、`REPLICAS`、`TIMESTAMP`、`TIMESTAMP_FORMAT` が含まれます。型は `BOOLEAN` や `BIGINT` から `DECIMAL`、`ARRAY`、`MAP`、`STRUCT` まで用意されており、カスタム型を登録することも可能です。再構成（Reconstruction）は、プロジェクション、入れ子構造の平坦化、キャスト、および `NULL` 処理のための条件式を指します。

**実習。** `02-enrichment.sql` は、この章全体の内容であり、次章のジョインに関する内容の半分も占めています。カタログに存在しない値には `COALESCE`、等級には `CASE`、国名の正規化には `UCASE`、換算金額には `CAST` を使用しています。

### Chapter 11 — 中級および上級ストリーム処理

**本書の内容。** ksqlDB のジョインは Kafka Streams と同じルールに従います。ストリーム対ストリームのジョインには `WITHIN` でウィンドウを設定する必要があり、コレクション間のジョインではキーとパーティション数が一致している必要があります。また、`PARTITION BY` は `selectKey` + リパーティション・トピックを SQL で記述したものです。集計は常に **テーブル** を返し、`GROUP BY` が必要であり、プロジェクション内の非集計カラムはすべて `GROUP BY` に含める必要があります。ウィンドウには `WINDOW TUMBLING`、`WINDOW HOPPING`、`WINDOW SESSION` があり、それぞれ `GRACE PERIOD` を受け取ります。複数のカラムでグループ化すると `|+|` で連結された複合キーになりますが、プルクエリではこれをそのまま使用する必要があります。ユーザー定義関数（UDF, UDAF, UDTF）は、extension ディレクトリに配置する Java クラスです。

**実習。** `03-aggregations.sql` では、`orders_usd` に対して、ウィンドウなし、tumbling、session の3つのテーブルを作成します。次に、`05-queries.sql` が重要な違いを示しています。

* **Push** (`EMIT CHANGES`) は変更を購読し、自動的には終了しません。
* **Pull** は現在の状態を返し、終了します。これは ksqlDB が直接 materialize したテーブルに対してのみ可能です。

`revenue_by_product` に対するプルクエリは、Streams セクションの第4章で扱ったインタラクティブクエリと同じものであり、自作の HTTP ハンドラーではなく SQL を通じて到達したものです。
`streams-lab.sh query store/revenue-by-product/OLJCESPC7Z` と
`SELECT ... FROM revenue_by_product WHERE product_id = 'OLJCESPC7Z';` を比較することは、これら2つのセクションが同じエンジンであることを示す最も明白な証拠です。

## テスト、モニタリング、およびデプロイ（第12章）

**本書の内容。** ksqlDB クエリは **`ksql-test-runner`** でテストします。これは、ステートメントファイル、入力ファイル、期待される出力ファイルを受け取り、ブローカーを必要としません。Kafka Streams トポロジは **`kafka-streams-test-utils`** でテストします。`TopologyTestDriver` がシミュレートされたランタイム上で実際のトポロジを実行し、`MockProcessorContext` がプロセッサ単体のユニットテストを行います。ベンチマークについては、コードは JMH、クラスターは Kafka コンソール perf ツールを使用します。モニタリングとは、コンシューマーラグ、スループット、Kafka Streams が既に公開している JMX メトリック、およびログ率を指します。デプロイとは、コンテナ、および手動で変更したくないもののための headless モードを指します。

**実習。**

```shell
# トポロジーテスト: ブローカーも、ネットワークもなしにどこでも実行
(cd src/kafka/streams-lab && ./gradlew test)

# ksqlDB クエリテスト: 同じ概念を SQL で
./src/kafka/ksqldb-lab.sh test

# モニタリング: 実習ごとの lag、および各実習が作成した内部トピック
./src/kafka/streams-lab.sh lag stateful
./src/kafka/streams-lab.sh internal
./src/kafka/kafka-admin.sh groups

# Headless デプロイ: サーバーが headless.sql のみを実行し、それ以外は何もしない
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml \
    -f compose.kafka-ksqldb.yaml -f compose.kafka-ksqldb-headless.yaml up -d ksqldb-server
```

headless が起動している間は `ksqldb-lab.sh` は動作しません。そこがポイントです。ステートメントを送信する場所がありません。

この章のメトリックに関する部分は、ラボよりもデモ自体の方が既に詳しく扱っています。ブローカーが OpenTelemetry Java agent と JMX ターゲットを付けて動作しているため、Kafka 自体のメトリックが既に collector に取り込まれています。[`README.md`](README.md) を参照してください。

## 書籍とKafka 4.x の相違点

本書はKafka Streams 2.7を基準に書かれていますが、デモでは4.3を使用しています。本書で名前として挙げられているいくつかのAPIは、非推奨（deprecated）を経て削除されており、その際に発生するコンパイルエラーが必ずしも明確ではない場合があります。以下は、ラボのコードで使用しているマッピングです。

| 書籍 (2.7) | Kafka 4.x |
| --- | --- |
| `TimeWindows.of(size)` | `TimeWindows.ofSizeWithNoGrace(size)` / `ofSizeAndGrace(size, grace)` |
| `SessionWindows.with(gap)` | `SessionWindows.ofInactivityGapWithNoGrace(gap)` / `…AndGrace(gap, grace)` |
| `JoinWindows.of(diff)` | `JoinWindows.ofTimeDifferenceWithNoGrace(diff)` / `…AndGrace(diff, grace)` |
| `stream.branch(p1, p2)` が配列を返す | `stream.split().branch(p, Branched.as(name))…` が `Map` を返す |
| `stream.through(topic)` | `stream.repartition(Repartitioned…)` |
| `transform` / `transformValues` | `process` / `processValues` |
| `cache.max.bytes.buffering` | `statestore.cache.max.bytes` |
| `default.deserialization.exception.handler` | `deserialization.exception.handler` |

grace period の変更は、単なる名前の変更以上の意味を持ちます。2.7ではウィンドウのデフォルトの grace period は24時間でしたが、3.0からは必ず指定する必要があります。また、`…WithNoGrace` は、遅れて到着したレコードを即座に破棄することを意味します。そのため、このラボのすべてのウィンドウでは、grace period を明示的に指定しています。

## トラブルシューティング

**`orders.enriched` に何も表示されない。** デモが注文を作成している必要があります。
フルプロファイルが表示されており、`checkout` が動作しているか確認してください。
`./src/kafka/streams-lab.sh peek orders 3` を実行することで、そもそも何かが届いているかを確認できます。

**トピックが存在しない。** デモのブローカーは、意図的に `auto.create.topics.enable=false` で動作しています。`./src/kafka/streams-lab.sh topics` を実行してください。Kafka Streams の *内部* トピック（リパーティションとチェンジログ）は例外です。これらのトピックは、その設定に関わらず、アプリケーション自身の admin client によって作成されます。

**stateful ラボが開始直後に失敗する。** ほとんどの場合、co-partitioning の問題です。`orders.enriched` と `products` のパーティション数が異なっています。エラーメッセージに、問題となっている 2 つのトピック名が表示されます。

**ウィンドウの実習で何も出力されない。** レコードが届いていないためストリーム時間が進んでおらず、`STREAMS_LAB_SUPPRESS=true` の設定では、ウィンドウが閉じるまで何も放出されません。注文を 1 つ入れるか、suppression をオフにしてください。

**ksqlDB が起動しない。** 単一ブローカーの場合、すべての内部トピックはレプリカを 1 つ必要とします。オーバーレイで `KSQL_KSQL_INTERNAL_TOPIC_REPLICAS` と関連する 2 つの設定を行っているのはそのためです。これらを削除すると、レプリカ数ではなく command トピックに言及するエラーが発生します。

**ksqlDB が `orders` トピックを読み込めない。** スキーマレジストリを使用していない protobuf であるためです。代わりに、Streams 側が作成する `orders.enriched` を読み込んでください。

**ラボを切り替えると、すべてが最初から再生されているように見える。** 各実習には独自の `application.id` が設定されているため、それぞれ独自のコンシューマーグループ、オフセット、状態を持ちます。これは意図的な挙動です。実習を切り替えた際に、他の実習のポジションを引き継いではいけないからです。また、`auto.offset.reset=earliest` が設定されているため、新しい実習はトピックの最初から開始されます。

**実習を再実行すると、出力が 2 倍になる。** コンシューマーグループを削除してもリセットにはなりません。リパーティショントピックには前回の実行で書き込まれた内容がそのまま残っているため、次回の実行時にそれを読み込み、*さらに* 書き込んでしまいます。このラボでの測定では、グループ削除後のウィンドウジョインにおいて、129 件のラインアイテムに対して 276 件が出力されました。内部トピックまで削除する `streams-lab.sh reset windows`（`kafka-streams-application-reset` を実行）を行った後には、正確に 129 件が出力されました。

**すべての stateful 実習が UnsatisfiedLinkError で終了する。** RocksDB のネイティブライブラリには `libstdc++.so.6` が必要ですが、musl ベースのイメージには含まれていません。stateless の実習は状態保存領域を持たないため正常に動作するため、最初の `Materialized` に遭遇するまではイメージに問題がないように見えます。ラボの Dockerfile で glibc JRE を使用しているのは、まさにこのためです。

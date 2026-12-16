<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# OpenTelemetry デモのための Kafka ラボ

> このドキュメントは [README.md](README.md)（英語原文）の日本語翻訳版です。コマンド、パス、ファイル名、設定値は原文のまま残し、説明文のみを翻訳しています。原文が更新された場合は、このドキュメントも併せて更新する必要があります。
>
> 日本語訳は各ドキュメントの隣に `.ja.md` として置いてあります — [src/kafka/README](src/kafka/README.ja.md) · [OPERATIONS](src/kafka/OPERATIONS.ja.md) · [MULTI-NODE](src/kafka/MULTI-NODE.ja.md) · [REPLICATION-LAB](src/kafka/REPLICATION-LAB.ja.md) · [TRANSACTIONS-LAB](src/kafka/TRANSACTIONS-LAB.ja.md) · [COMMITS-AND-OFFSETS](src/kafka/COMMITS-AND-OFFSETS.ja.md) · [MULTI-THREADED-CONSUMER](src/kafka/MULTI-THREADED-CONSUMER.ja.md) · [STREAM-PROCESSING-LAB](src/kafka/STREAM-PROCESSING-LAB.ja.md) · [METRICS-MANUAL](src/kafka/METRICS-MANUAL.ja.md) · [tools/grafana-shared](tools/grafana-shared/README.ja.md)。このうち `src/kafka/README.ja.md` と `STREAM-PROCESSING-LAB.ja.md` は、このバンドルの以前のリビジョンから翻訳したものです。内容が食い違う場合は英語版が現在の状態です。

おもちゃのデータセットではなく、[OpenTelemetry デモ](https://github.com/open-telemetry/opentelemetry-demo)自身の `orders` トピックに対して Kafka を一通り実習したものです。複製と ISR、トランザクションと exactly-once、コンシューマーのスレッディングモデル、Streams と ksqlDB、3台のマシンにまたがるクラスター、そしてそれらが壊れたときに何をするか。

これはデモのフォークではありません。この作業そのものに当たる部分 — 上流に存在しないファイルと、デモ自身のファイルに対する1つのパッチ — だけを収めています。そのため、適用は誰かが複製したデモ全体からではなく、自分で選んだ上流のコミットから始められます。

同じ問いを RabbitMQ で扱ったもの — 同じ注文ドメインを RabbitMQ で組み、興味深い違いがすべてメッセージング側に出るようにしたもの — は、このリポジトリの [`main`](../../tree/main) ブランチにあります。2つのブランチは履歴を共有していません。こちらは OpenTelemetry デモのチェックアウトに重ねるもので、あちらはそれ自体が独立したプロジェクトです。

## ここに含まれているもの

```text
compose.kafka-cluster.yaml           three brokers, rack aware, RF=3
compose.kafka-multinode.yaml         one broker per machine: real addresses, SASL_SSL
compose.kafka-multinode-clients.yaml the demo's own services against that cluster
compose.kafka-replication.yaml       replication factor vs min.insync.replicas
compose.kafka-transactions.yaml      the transactions lab
compose.kafka-consumer.yaml          the multi-threaded consumer lab
compose.kafka-consumer-jdk25.yaml    the same lab on JDK 25, for virtual threads
compose.kafka-streams.yaml           Kafka Streams
compose.kafka-streams-cluster.yaml   Streams across several instances
compose.kafka-ksqldb.yaml            ksqlDB
compose.kafka-ksqldb-cluster.yaml    ksqlDB with more than one server
compose.kafka-ksqldb-headless.yaml   ksqlDB headless mode
compose.kafka-secure.yaml            SASL/PLAIN, per-service principals, ACLs
compose.kafka-mirror.yaml            a second cluster + MirrorMaker 2
compose.kafka-scale.yaml             scaled consumer groups, for rebalancing
compose.kafka-data.yaml              a named volume for the broker's log directory
compose.slow-host.yaml               looser healthcheck budgets
compose.dir-mounts.yaml              directory mounts, for hosts where file mounts fail
compose.dir-mounts-observability.yaml  the same, for the observability overlay

src/kafka/
  README.md                   ここから始める: 各オーバーレイが何を示し、どう実行するか
  OPERATIONS.md               運用ランブック: トリアージ、何を保存するか、取り返しのつかない操作
  MULTI-NODE.md               3台のマシンに3つのブローカー、そしてその静かな失敗
  REPLICATION-LAB.md          RF × minISR の実測、そして ack が fsync ではない理由
  TRANSACTIONS-LAB.md         フェンシング、abort の可視性、開いたトランザクションと LSO
  COMMITS-AND-OFFSETS.md      コミットが保存するもの、自動コミットが失うもの
  MULTI-THREADED-CONSUMER.md  3つのスレッディングモデルの実測
  STREAM-PROCESSING-LAB.md    Streams と ksqlDB を演習ごとに
  METRICS-MANUAL.md           実在するブローカーのメトリクスと、それを取るクエリ
  kafka-admin.sh              トピック、ラグ、オフセット、ACL、クォータ、再割り当て
  multinode.sh                マシンをまたぐクラスターの事前確認と状態表示
  multinode-certs.sh          そのクラスターが必要とする TLS 資材
  streams-lab/   ksqldb-lab/   consumer-lab/   replication-lab/   transactions-lab/
                              ラボ本体と、その実行スクリプト

src/checkout/kafka/           admin.go, sasl.go, sasl_test.go — デモのプロデューサー用の新規ファイル
test/                         ハーネス: ISR、リバランス、パイプライン、モニタリング、
                              信頼性、パラメーター、コンシューマー、および demo-doctor.sh
tools/grafana-shared/         複数のプロジェクトで共有する Grafana コンテナ1つ

integration.patch             デモに既にあるファイルへの変更すべて
```

## 2種類の変更を、分けて保つ

大半はデモに触れずに付け足すものです — オーバーレイ、`src/kafka/`、テストハーネス。これらはここでは普通のファイルで、コピーして入れます。

小さい方は、デモに既にあるファイルを変更するものです。`accounting` と `fraud-detection` は `isolation.level=read_committed` と任意の SASL で読むようになり、`checkout` は SASL に対応したクライアントを得ました。そしてそれらを結びつける共有ファイル（`.env`、`Makefile`、compose ファイル群、ブローカーの Dockerfile）。これらは実際のチェックアウトの上でしか意味を持ちません。だからチェックアウトにあるものを上書きしてしまう裸のファイルとしてではなく、パッチとして運びます。

## 適用する

```sh
git clone https://github.com/open-telemetry/opentelemetry-demo.git
cd opentelemetry-demo

# the standalone pieces. -a keeps the scripts executable, and the trailing
# /. merges into the directories the demo already has
cp -a /path/to/bundle/src/.   ./src/
cp -a /path/to/bundle/test/.  ./test/
cp -a /path/to/bundle/tools/. ./tools/
cp -a /path/to/bundle/compose.*.yaml ./

# the changes to the demo's own files
git apply --check /path/to/bundle/integration.patch   # always this first
git apply /path/to/bundle/integration.patch

cat src/kafka/README.md
```

`-a` はスクリプトの実行権限を保ち、末尾の `/.` はデモに既にあるディレクトリへ統合します。

パッチは上流のコミット [`734e9585`](https://github.com/open-telemetry/opentelemetry-demo/commit/734e958588d593ec5fb0ac68914df25ab3fb93eb)（2026-07-27）に対して作成しました。追跡しているブランチではなく、一つのコミットのスナップショットです。そのため、より新しいチェックアウトに対しては `--check` が、まだ当てられるかどうかを教えてくれます。当たらない場合は `git checkout 734e9585` で当たるツリーになり、ラボはそれより新しいものに依存していません。

## ここに意図的に含めていないもの

**デモ自身。** `integration.patch` の中のコンテキスト行を除けば、上流のものは何も再掲していません。自分で選んだコミットで、自分でクローンしてください。

**書籍の要約。** この作業の元になったものには、*Kafka: The Definitive Guide* と *Mastering Kafka Streams and ksqlDB* の章ごとの詳細な要約が含まれていました。それらは書籍本文の代わりになってしまうほど近いので、公開していません。ラボが特定の章をなぞっている箇所にはその旨を書いてあり、説明は書籍が担うべきものです。

**韓国語のドキュメント。** これらのドキュメントは韓国語を既定とし、英語を併置する形で書かれていました。ここでは英語が既定で、韓国語版は含めていません。英語のドキュメントにはそれぞれ日本語訳（`.ja.md`）を隣に置いてあります。`src/kafka/README.ja.md` と `STREAM-PROCESSING-LAB.ja.md` は以前のリビジョンに由来し、現在の英語版が述べていることの一部をカバーしています。残りは現在の本文から翻訳したものです。

## 何を検証したか

各ラボのドキュメントに、何を実測し何をしていないかの注記があります — 大半は実際のブローカーに対して動かしていますが、マルチノードクラスターと運用ランブックは、書かれた環境に Docker デーモンがなかったため動かしていません。その注記をここに要約せず各ドキュメントに置いてあるのは、細部こそが価値だからです。

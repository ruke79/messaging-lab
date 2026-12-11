<!-- SPDX-License-Identifier: Apache-2.0 -->

# Kafka: The Definitive Guide + Mastering Kafka Streams and ksqlDB, 応用編

> このドキュメントは [README.md](README.md)（英語原文）の日本語翻訳版です。コマンドや
> パス、ファイル名は原文のままにしており、説明文とコードブロック内の説明のみを
> 翻訳しています。原文が更新された場合は、このドキュメントも併せて更新する必要があります。
>
> 日本語訳の一覧(英語原文の隣に `.ja.md` があります):
>
> - [src/kafka/README.ja.md](src/kafka/README.ja.md)
> - [OPERATIONS.ja.md](src/kafka/OPERATIONS.ja.md)
> - [MULTI-NODE.ja.md](src/kafka/MULTI-NODE.ja.md)
> - [REPLICATION-LAB.ja.md](src/kafka/REPLICATION-LAB.ja.md)
> - [TRANSACTIONS-LAB.ja.md](src/kafka/TRANSACTIONS-LAB.ja.md)
> - [COMMITS-AND-OFFSETS.ja.md](src/kafka/COMMITS-AND-OFFSETS.ja.md)
> - [MULTI-THREADED-CONSUMER.ja.md](src/kafka/MULTI-THREADED-CONSUMER.ja.md)
> - [STREAM-PROCESSING-LAB.ja.md](src/kafka/STREAM-PROCESSING-LAB.ja.md)
> - [METRICS-MANUAL.ja.md](src/kafka/METRICS-MANUAL.ja.md)
> - [tools/grafana-shared/README.ja.md](tools/grafana-shared/README.ja.md)

Kafkaの3〜12章と、Kafka Streams / ksqlDBの本の2〜12章について、おもちゃのデータセットではなく
[OpenTelemetry デモ](https://github.com/open-telemetry/opentelemetry-demo)の実際の
`orders` トピックに対して実習したものです。

これはデモのフォークではありません。この作業そのものに当たる部分 — 上流に存在しないファイルと、
デモ自身のファイルに対する1つのパッチ — だけを収めているので、適用は誰かのデモの複製からではなく、
自分で選んだ上流のコミットから始められます。

同じ問いをRabbitMQで扱ったもの — 同じ注文ドメインをRabbitMQで組んだもの — は、このリポジトリの
[`main`](../../tree/main) ブランチにあります。2つのブランチは履歴を共有していません。

## ここに含まれているもの

```text
compose.kafka-cluster.yaml       rack awareness を使うブローカー3台 Kafka
compose.kafka-scale.yaml         スケールされたコンシューマーグループ
compose.kafka-secure.yaml        SASL/PLAIN 認証 + authorizer
compose.kafka-mirror.yaml        2番目のクラスター + MirrorMaker 2
compose.kafka-streams.yaml       Kafka Streams ラブ (2~7章)
compose.kafka-ksqldb.yaml        ksqlDB ラブ (8~11章)
compose.kafka-ksqldb-headless.yaml   headless デプロイモード (12章)
src/kafka/
  Dockerfile                    ブローカーイメージ (KRaft, rack認識, OTel エージェント)
  README.md                     各オーバーレイが何を示し、どのように実行するか
  STREAM-PROCESSING-LAB.md      章別要約 + 各実習の意図
  kafka-admin.sh                admin CLI: トピック, ACL, コンシューマーグループ, 再割り当て
  kafka-mirror.sh               MirrorMaker 2 構成点検・検証
  streams-lab.sh, streams-lab/  Kafka Streams トポロジー 6個 (Kotlin) + テスト
  ksqldb-lab.sh, ksqldb-lab/    ksqlDB SQL スクリプト + ksql-test-runner ケース
test/kafka-reliability/
  run-reliability-test.sh       シナリオハネス (ブローカー再起動, パーティション, 毒薬...)
integration.patch                この作業中にデモが元々持っていたサービス
                                  (accounting, checkout, fraud-detection) と共有ファイル
                                  (.env, Makefile, compose.full.yaml, CHANGELOG.md) を
                                  変更する部分 -- 以下参照
```

## 2種類の変更、個別に保管

この作業の大部分は自己完結的です。新しい compose オーバーレイと新しい `src/kafka/` サブツリーは、
デモに影響を与えることなく、単に追加するだけです。それらのファイルはここにそのままコピーしてあります。

より小規模な変更は、デモが既に持っているサービスを変更します。具体的には、`accounting` は
`isolation.level=read_committed` とオプションの SASL を使用して読み込み、`fraud-detection` も同様になり、
`checkout` は SASL を認識する Kafka クライアントを持つようになります。これらすべてを紐付ける
共有ファイル（`.env`, `Makefile`, `compose.full.yaml`, `CHANGELOG.md`）が追加されます。これらは
デモのツリー全体に適用したときにのみ意味を持つため、実際のチェックアウトにあるものを静かに
上書きする個別のファイルとしてではなく、パッチとして保管します。

## デモのチェックアウトに適用する

```sh
git clone https://github.com/open-telemetry/opentelemetry-demo.git
cd opentelemetry-demo

# 独立した断片をコピーして入れる。-a はスクリプトの実行権限を保ち、
# 末尾の /. はデモに既にあるディレクトリへ統合します
cp -a /path/to/bundle/src/.   ./src/
cp -a /path/to/bundle/test/.  ./test/
cp -a /path/to/bundle/tools/. ./tools/
cp -a /path/to/bundle/compose.*.yaml ./

# デモ自身のファイルへの変更。--check を必ず先に
git apply --check /path/to/bundle/integration.patch
git apply /path/to/bundle/integration.patch

# 何を実行するか読む
cat src/kafka/README.md
cat src/kafka/STREAM-PROCESSING-LAB.md
```

抽出した時点よりも対象のチェックアウトが進んでいる場合は、まず
`git apply --check integration.patch` を試してみてください — このパッチは追跡しているブランチではなく、
一つのコミットのスナップショットです。

## 基準にした上流のコミット

パッチは上流のコミット
[`734e9585`](https://github.com/open-telemetry/opentelemetry-demo/commit/734e958588d593ec5fb0ac68914df25ab3fb93eb)
(2026-07-27) に対して作成しました。追跡しているブランチではなく一つのコミットのスナップショットなので、
より新しいチェックアウトに当てられるかどうかは `--check` が教えてくれます。当たらない場合は
`git checkout 734e9585` で当たるツリーになり、ラボはそれより新しいものに依存していません。

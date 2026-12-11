<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->

# Kafka メトリクスの読み方: Prometheus と Grafana

以下のクエリとメトリクス名は、すべて稼働中のパイプラインに対して実行し、その結果をコピーしたものです。ここでは、名前が皆さんの予想とは**異なる**ため、この点は通常以上に重要です。これらのメトリクスは OTLP を介して送られ、Prometheus が取り込み時に書き換えるからです。

## 数値のソースについて

ブローカーの JMX を直接スクレイピングしているわけではありません。フローは以下の通りです。

```text
kafka  ──(kafkametrics receiver, every 10s)──▶  otel-collector
                                                     │ OTLP/HTTP
                                                     ▼
                                        prometheus /api/v1/otlp
                                                     │
                                                     ▼
                                                  grafana
```

レシーバーは `src/otel-collector/otelcol-config-full.yml` で、`brokers`、`topics`、`consumers` という 3 つのスクレイパーを使用して設定されており、コレクターがその結果を Prometheus のネイティブ OTLP エンドポイント (`otelcol-config-observability.yml`) へ送信します。Prometheus に対して Kafka のスクレイプターゲットが与えられることはありません。メトリクスは Prometheus へ *プッシュ* される仕組みになっています。

クエリを書く前に知っておくべき、重要な点が 2 つあります。

* **解像度はコレクターの 10 秒間隔**であり、Prometheus の `scrape_interval` ではありません。
* **メトリクスは、何かがそれを生成したときにのみ存在します。**
  オフセットを一度もコミットしたことがないグループに対しては、`kafka_consumer_group_lag_ratio` のシリーズは存在しません。その場合、結果が空になるのは正常な回答であり、クエリの不備ではありません。

## メトリクス名（と `_ratio` の罠）

実際に Prometheus に格納されたものをリストアップします：

```promql
{__name__=~"kafka.*"}
```

```text
kafka_brokers
kafka_consumer_group_lag_ratio
kafka_consumer_group_lag_sum_ratio
kafka_consumer_group_members
kafka_consumer_group_offset_ratio
kafka_consumer_group_offset_sum_ratio
kafka_partition_current_offset_ratio
kafka_partition_oldest_offset_ratio
kafka_partition_replicas
kafka_partition_replicas_in_sync
kafka_topic_partitions
```

**そのうち 5 つは末尾が `_ratio` となっていますが、これらは比率（ratio）ではありません。** Prometheus の OTLP 変換処理では単位のサフィックスが付与されます。レシーバーがこれらのゲージを無次元単位の `1` として宣言すると、Prometheus はそれを `ratio` と表記します。
`kafka_consumer_group_lag_ratio` はレコードのラグであり、`kafka_partition_current_offset_ratio` はオフセットです。一方で、`kafka_brokers`、`kafka_topic_partitions`、`kafka_partition_replicas` のように、実際の単位を持つものにはサフィックスが付与されません。

`kafka_consumer_group_lag` と推測してクエリを投げても、何も返ってこず、静かに空の結果が返るだけです。クエリの結果が空だった場合は、まず上記のリストと名前が一致しているか確認してください。

| メトリクス | ラベル | 内容 |
| --- | --- | --- |
| `kafka_brokers` | *(none)* | レシーバーから確認可能なブローカー数 |
| `kafka_topic_partitions` | `topic` | パーティション数 |
| `kafka_partition_current_offset_ratio` | `topic`, `partition` | ログの末尾オフセット (log end offset) |
| `kafka_partition_oldest_offset_ratio` | `topic`, `partition` | 最古の保持オフセット (earliest retained offset) |
| `kafka_partition_replicas` | `topic`, `partition` | 割り当てられたレプリカ数 |
| `kafka_partition_replicas_in_sync` | `topic`, `partition` | ISR 内のレプリカ数 |
| `kafka_consumer_group_lag_ratio` | `group`, `topic`, `partition` | パーティションごとのラグ |
| `kafka_consumer_group_offset_ratio` | `group`, `topic`, `partition` | コミットされたオフセット |
| `kafka_consumer_group_members` | `group` | 現在コンシューマーグループに所属しているメンバー数 |

## Prometheus へのアクセス方法

プロキシを経由する場合、`ENVOY_PORT` に従います。

```text
http://localhost:8080/     →  the demo, with Grafana at /grafana and Jaeger at /jaeger
```

Prometheus 自体は `PROMETHEUS_HOST_PORT` で直接公開されています（デフォルトは 9090 で、変更可能です。詳細は [README.md](README.md) の「ホストポートが既に使用されている場合」を参照してください）。

```text
http://localhost:9090/query
```

ブラウザを使わず、シェルから実行する場合：

```sh
docker exec prometheus wget -qO- \
  'http://localhost:9090/api/v1/query?query=kafka_brokers'
```

## 実用的な問いに答えるクエリ

すべて測定済みです。表示されている数値は、1つのブローカー、3つのパーティションを持つ `orders` トピック、および1つの `accounting` コンシューマーを使用した実行結果に基づいています。

### 遅延が発生している人はいますか？

```promql
sum by (group) (kafka_consumer_group_lag_ratio)
```

```text
{group="accounting"} = 0        # keeping up
{group="accounting"} = 600      # after the consumer was stopped for 90s
```

トピックごとに、グループが複数読み取っている場合：

```promql
sum by (group, topic) (kafka_consumer_group_lag_ratio)
```

ラグ（Lag）だけでは「一時的な遅れ」と「遅延の進行」を区別できないため、変化の方向と組み合わせて確認します：

```promql
sum by (group) (deriv(kafka_consumer_group_lag_ratio[5m]))
```

```text
{group="accounting"} = 1.43     # gaining 1.43 records of lag per second
```

値が正かつ継続している場合は、コンシューマーがプロデューサーよりも遅いことを意味します。ラグがゼロで微分値が正の場合は早期警告であり、ラグが大きく微分値が負の場合は、バックログがすでに解消されつつあることを示します。

### グループは実際に稼働していますか？

```promql
kafka_consumer_group_members
```

```text
{group="accounting"} = 1
{group="accounting"} = 0        # nothing is consuming
```

ラグが増加しているのにメンバーがゼロである場合は、コンシューマーが停止しています。一方で、ラグがゼロでメンバーもゼロである場合は、処理が完了してグループが終了したことを意味します。どちらも「ゼロ」という同じ数値ですが、意味は正反対です。そのため、この指標は単独ではなく、ラグと併せて確認する必要があります。

### トピックはどのくらいの速さで書き込まれていますか？

オフセットのメトリクスは**ゲージ**であるため、`rate()` ではなく `deriv()` を使用してください。

```promql
sum(deriv(kafka_partition_current_offset_ratio[5m]))
```

```text
5.74    # records per second
```

同じデータに対して `rate()` を使用したところ、全く同じ瞬間に `4.38` という値が返されました。`rate()` はカウンター向けに設計されています。つまり、値の減少をカウンターのリセットとして扱い、値を再び加算します。そのため、オフセットが再開されたパーティション（トピックの再作成や、保持期間の経過による追いつきなど）では、実際に発生した減少ではなく、架空の大きなスパイクが発生してしまいます。
`deriv()` はサンプルに直線を当てはめる手法であり、リセットのロジックを持たないため、ゲージにはこちらが適しています。

トピックごと：

```promql
sum by (topic) (deriv(kafka_partition_current_offset_ratio[5m]))
```

### レプリケーションは正常ですか？

```promql
kafka_partition_replicas - kafka_partition_replicas_in_sync > 0
```

結果が空であることは正常な状態を意味しますが、これでは `0` と表示されるべきダッシュボードのパネルとしては不自然です。そこで、下限値を設定します。

```promql
count(kafka_partition_replicas - kafka_partition_replicas_in_sync > 0) or vector(0)
```

```text
0
```

これはレプリケーションされたクラスターにおいてのみ意味を持ちます。デフォルトのシングルブローカー構成では、すべてのパーティションに1つのレプリカしか存在せず、それらは常に同期されているため、構造上必ず `0` になります。値が変化することを期待する前に、まずは `make start-kafka-cluster` を実行してください。

### トピックにはどれくらいのデータが含まれていますか？

```promql
kafka_partition_current_offset_ratio - kafka_partition_oldest_offset_ratio
```

```text
{topic="orders", partition="0"} = 600
{topic="orders", partition="1"} = 650
{topic="orders", partition="2"} = 300
```

これはパーティションごとに保持されているレコード数です。保持ポリシーによる削除が始まると増加が止まるため、保持機能が正しく動作しているかを確認する指標になります。また、パーティション間の差は、レコード数でカウントされるデータの偏り（スキュー）を把握するための重要な鍵となります。

**バイト数**についても同様のことが言えますが、その場合はブローカーに直接問い合わせる必要があります。コレクターのレポートにはパーティションサイズが含まれていないため、これはクエリではなく CLI による回答となります。

```sh
docker exec kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server kafka:9092 \
  --topic-list orders --describe
```

これにより長い JSON 行が 1 行出力されるので、そこからサイズを抽出します。

```sh
docker exec kafka /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server kafka:9092 \
  --topic-list orders --describe \
  | tail -1 | tr '{' '\n' | grep -oE '"partition":"orders-[0-9]+","size":[0-9]+'
```

```text
"partition":"orders-0","size":21847
"partition":"orders-1","size":114
"partition":"orders-2","size":167
```

これは、意図的に特定のホットキーを使用して書き込んだトピックで測定したものです。レコード数とバイト数では、「どの」パーティションがホットであるかについては一致しますが、レコードサイズが変動する場合、「どの程度」ホットであるかについては一致しません。

### ロードは均等に分散されていますか？

```promql
max(kafka_partition_current_offset_ratio) by (topic)
  / avg(kafka_partition_current_offset_ratio) by (topic)
```

`1` は均等です。ホットキーが存在すると、パーティション数に偏る傾向があります。ここではバイト数ではなくレコード数をカウントしているため、レコードサイズが一定のトピックであれば、上記の `log-dir` のサイズと同じ結果が得られますが、サイズが変動するトピックではそうなりません。ディスクの負荷を確認する場合は、`kafka-log-dirs.sh` から出力されるバイト数を使用してください。

## Grafana での設定

Grafana は `http://localhost:8080/grafana/` でアクセスできます（プロキシ経由のため、`ENVOY_PORT` に従います）。Prometheus データソースは `src/grafana/provisioning/datasources/default.yaml` として既にプロビジョニングされているため、設定は不要です。

パネルを作成する手順は以下の通りです：

1. **Dashboards → New → New dashboard → Add visualization** を選択し、データソースとして **Prometheus** を選びます。
2. クエリエディタを **Builder** から **Code** に切り替えます。Builder のメトリクス・ドロップダウンは名前の存在を確認するには便利ですが、これらのクエリは直接入力した方が早いです。
3. 上記のクエリを貼り付けます。ラグ（lag）のパネルについては、**Legend** を `{{group}}` に設定してください。これにより、シリーズがラベルセットとして表示されるのではなく、名前として表示されるようになります。
4. ラグやメンバーを表示するパネルには **Time series** を使用します。「レプリカ不足が発生しているか」を確認するパネルについては、`or vector(0)` の形式を用いた **Stat** パネルを使用するのが最適です。これにより、結果が空の場合でも "No data" ではなく `0` としてレンダリングされます。

これらの特定のメトリクスにおいて重要な設定が 2 つあります：

* **Min step**: `10s` 以上に設定してください。コレクターは 10 秒ごとにサンプルを生成するため、ステップ幅がこれより短いと、存在しないポイント間を補間してしまいます。
* **`deriv()` の範囲**: ウィンドウは `[5m]` のままにしてください。10 秒間隔の場合、`[1m]` 未満の範囲では回帰分析を安定させるためのサンプル数が不足し、パネルがノイズだらけになってしまいます。

また、デモには **Dashboards → OpenTelemetry** にもダッシュボードが含まれており、これらはブローカーではなく各サービスを対象としています。上記のクエリは、ブローカー側を補完するためのものです。

## クエリの結果が何も返ってこない場合

可能性の高い順に記載します：

1. **名前が間違っている** — `_ratio` サフィックスを確認してください。上記の表と照らし合わせて確認してください。
2. **そのシリーズがまだ生成されていない。** コミットされたオフセットがないグループには、ラグのシリーズが存在しません。まずは何かをコンシュームしてください。
3. **コレクターがブローカーに到達できていない。** `docker logs otel-collector | grep -i kafka` でレシーバー自体のエラーを確認できます。それ以外のパイプラインについては `./test/demo-doctor.sh` で確認してください。
4. **Prometheus にメトリクスはあるが、直近のものではない。** これらはスクレイプではなくプッシュされるため、コレクターが停止していると、スクレイプ対象の `up` メトリクスに目に見えるギャップができるのではなく、最後の値が古いまま残ります。そのため、確認すべき `up{job="kafka"}` 自体が存在しません。

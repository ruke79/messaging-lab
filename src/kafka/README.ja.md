<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->
# Kafka

> このドキュメントは [README.md](README.md)(英語原文) の日本語翻訳版です。コマンド、
> 設定値、ログ・メトリクスの出力は原文のまま残し、説明文とコードブロック内のコメントのみ
> 翻訳しています。原文が更新された場合は、このドキュメントも併せて更新する必要があります。

checkout サービスを accounting、fraud-detection サービスと接続するメッセージキューとして
Kafka を使用します。

Kafka は KRaft モードで動作します。環境変数はデプロイ時に置換されます。

## 注文パイプライン

`checkout` は、決済された注文ごとに protobuf でエンコードされた `OrderResult` を 1 つ、`orders` トピックに送信します。独立した 2 つのコンシューマーグループがこれを読み取ります。

| コンポーネント | 役割 | グループ |
| --- | --- | --- |
| `checkout` | プロデューサー | — |
| `accounting` | コンシューマー、注文を Postgres に記録 | `accounting` |
| `fraud-detection` | コンシューマー、注文数を集計 | `fraud-detection` |

各コンシューマーは独自のグループを持っているため、両方ともすべての注文を受け取ります。

## トピックのプロビジョニング

ブローカーは `auto.create.topics.enable=false` で動作しています。`checkout` は起動時に admin client を使用してトピックを作成します。具体的には、トピックを describe してみて、ブローカーが `UNKNOWN_TOPIC_OR_PARTITION` を返した場合にのみ作成を行います。もしトピックが既に存在しており、設定されているパーティション数が既存の数より少ない場合は、`checkout` は拡張を行わず警告のみを残します。これは、パーティションを増やすと、そのトピックに既に存在するレコードのキーがパーティションにマッピングされる方式が変わってしまうためです。

トピックの作成に失敗した場合はログに記録されますが、`checkout` の開始自体は妨げられません。コンシューマーはトピックが出現するまでメタデータの取得をリトライします。

| 変数 | デフォルト値 | 効果 |
| --- | --- | --- |
| `KAFKA_TOPIC` | `orders` | トピック名 |
| `KAFKA_TOPIC_PARTITIONS` | `3` | 作成時のパーティション数 |
| `KAFKA_TOPIC_REPLICATION_FACTOR` | `1` | パーティションあたりのレプリカ数 |
| `KAFKA_TOPIC_MIN_INSYNC_REPLICAS` | `1` | 書き込みを ack する必要があるレプリカ数 |

## プロデューサー設定

`checkout` は冪等プロデューサーとして動作します：

* `acks=all` — すべての in-sync replica が保持している場合にのみ、書き込みが ack されます。
* `enable.idempotence=true` — レコードがシーケンス番号を持っているため、ack の紛失後に再試行が行われても、2回 append される代わりにブローカー側で重複が排除されます。Sarama はこれを実現するために `acks=all`、`retries >= 1`、および接続あたりの in-flight リクエストを 1 つにすることを要求しますが、プロデューサーはこのように設定されています。
* 再試行は無効にする代わりにバックオフで制限されているため、リーダー選挙の失敗が注文の失敗として現れることはありません。
* レコードは注文 ID をキーとして割り当てられるため、1 つの注文に関するすべてのイベントが同じパーティションに送られ、順番に消費されます。
* `compression.type=snappy`。
* `client.id=checkout` — ブローカー側のログ、メトリクス、クォータによって、トラフィックをサービスごとに区別できます。

## コンシューマー設定

両方のコンシューマーは、同じ信頼性の原則を共有しています。

* `auto.offset.reset=earliest` — 新しく参加したグループが参加を完了する前に生成された注文を、静かにスキップすることなく処理します。
* **オフセットは注文の処理が終わった後にのみ進みます。** `accounting` は `enable.auto.offset.store` をオフにし、Postgres に書き込んだ後にオフセットを保存します。一方、`fraud-detection` は `enable.auto.commit` をオフにしてバッチごとにコミットし、パーティションの回収時と終了時に同期コミットを追加で行います。これがないと、poll と write の間のクラッシュによって、それらの注文が永久にスキップされてしまいます。
* `partition.assignment.strategy=cooperative-sticky` — リバランスがグループ全体を停止させる代わりに、移動させる必要があるパーティションのみを移動させます。
* `group.instance.id` — `KAFKA_GROUP_INSTANCE_ID` を設定すると、コンシューマーが static member になり、再起動しても同じ identity で再度 join し、パーティションを維持してリバランスを誘発しません。デフォルトはオフです。これらのコンシューマーには保持すべき価値のあるローカル状態がなく、static member は終了時にグループを離れないため、それらのパーティションは `session.timeout.ms` が経過するまで未消費のまま残ります。各レプリカには独自の値が必要です。2つのメンバーが同じ instance ID を共有すると、互いに fence してしまいます。
* `client.rack`(`KAFKA_CLIENT_RACK`) — コンシューマーが自身の rack にある replica から取得するようにします。これはレプリカが2つ以上ある場合にのみ効果があります。
* `fraud-detection` は `max.poll.records` を 50 に制限しています。`kafkaQueueProblems` 機能フラグは、レコードごとに1秒間スリープさせるため、デフォルトの500個のバッチでは `max.poll.interval.ms` よりも時間がかかり、コンシューマーがグループから追放されて、消費の代わりにリバランスを繰り返すことになります。

`fraud-detection` には、`wakeup()` を呼び出して同期コミットを行った後にコンシューマーを閉じる終了フックも登録されているため、停止時には処理した分をコミットし、セッションタイムアウトを待たずにすぐにグループを離れます。static membership を有効にすると、設計上、この即時離脱を諦めることになります。

## ブローカー設定

`src/kafka/Dockerfile` で設定されており、デプロイごとにオーバーライドすることが可能です。

| 変数 | デフォルト値 | 効果 |
| --- | --- | --- |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | トピックを明示的にのみ作成 |
| `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE` | `false` | in-sync ではないレプリカは絶対にリーダーにならない — コミットされたレコードが失われない |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `1` | 自動生成される内部トピックのレプリケーションファクタ |
| `KAFKA_MIN_INSYNC_REPLICAS` | `1` | `acks=all` のブローカー全域における下限 |
| `KAFKA_BROKER_RACK` | `zone-a` | このブローカーが属するラック |
| `KAFKA_REPLICA_SELECTOR_CLASS` | `RackAwareReplicaSelector` | fetch において `client.rack` を尊重 |

## 失敗したレコード

問題に直面したコンシューマーは、再試行が有効かどうかを判断する必要があります。処理できなかったレコードのオフセットをコミットしてしまうと、そのレコードが失われてしまうからです。

**復旧によって解決できる失敗は、再試行します。** accountingがPostgresに接続できない場合、オフセットを進めずにそのレコードに戻って待機します。そのため、データベースが復旧すれば、その注文はそのまま残っています。保存されるまでは、何もackされません。

**再試行では解決できない失敗は、脇に避けておきます。** 有効な `OrderResult` ではないレコードは決してパースされないため、両方のコンシューマーはそれを破棄したり、後続のパーティションをブロックしたりする代わりに、`KAFKA_TOPIC_DLQ`（デフォルト値 `orders.dlq`）に送って次に進みます。各グループが独立してdead-letterを行うため、両方が読み取れないレコードは、グループごとに一度ずつ現れます。レプリカは元のキー、値、ヘッダーをそのまま保持しており、以下が追加されます：

| ヘッダー | 意味 |
| --- | --- |
| `demo.dlq.origin` | レコードが来た `topic-partition@offset` |
| `demo.dlq.consumer` | このレコードを放棄したグループ |

元の `traceparent` もそのまま保持されるため、dead-letterされたレコードも、自身を作成したトレースを依然として指し示しています。

```sh
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic orders.dlq --from-beginning \
  --property print.headers=true
```

チェックアウトは、dead letterトピックも `orders` と同じパーティション数、同じdurability設定で一緒にプロビジョニングします。

## コンシューマーグループのスケーリング

基本的には各コンシューマーが1つのレプリカで動作するため、各グループのメンバー1人が3つのパーティションをすべて保持します。作業を分散させるには、スケールさせたコンシューマーレイヤーでデモを起動してください：

```sh
make start-kafka-scale
```

または

```sh
docker compose -f compose.yaml -f compose.full.yaml \
  -f compose.kafka-scale.yaml up
```

`KAFKA_CONSUMER_REPLICAS` が各グループが受け取るレプリカ数を決定します。
`KAFKA_TOPIC_PARTITIONS` を超えるレプリカはアイドル状態になります。これは、グループ内で1つのパーティションに対して常に所有者が1人しか存在しないためです。レプリカには固定されたコンテナ名がないため、compose を通じてログを確認します：

```sh
docker compose -f compose.yaml -f compose.full.yaml \
  -f compose.kafka-scale.yaml logs -f fraud-detection
```

レプリカを1つ停止すると、cooperative リバランシングを確認できます。離脱するメンバーが保持していたパーティションのみが再割り当てされ、パーティションを維持したレプリカは引き続き消費を継続します。スケーリングを行う際は、`KAFKA_GROUP_INSTANCE_ID` を設定しないでください。すべてのレプリカが同じ static identity を主張してしまい、お互いをグループから fence してしまいます。

## トピックの本番環境運用

`src/kafka/kafka-admin.sh` は、本書でクラスターの点検や復旧を行う際に使用する管理作業をラップしています。デモで現在起動しているブローカーを対象に動作します。

```sh
./src/kafka/kafka-admin.sh topics                    # パーティション、レプリカ、デフォルトではない設定
./src/kafka/kafka-admin.sh unhealthy                 # under replicated, min ISR 状態, リーダーなし
./src/kafka/kafka-admin.sh groups                    # すべてのグループ、状態、メンバー
./src/kafka/kafka-admin.sh lag                       # コミットされたオフセット, log end offset, lag
./src/kafka/kafka-admin.sh reset fraud-detection earliest
./src/kafka/kafka-admin.sh reset fraud-detection 2026-01-01T00:00:00.000
./src/kafka/kafka-admin.sh offsets-save accounting /tmp/before.csv
./src/kafka/kafka-admin.sh offsets-load accounting /tmp/before.csv
./src/kafka/kafka-admin.sh config-set orders retention.ms=3600000
./src/kafka/kafka-admin.sh config-unset orders retention.ms
./src/kafka/kafka-admin.sh partitions 6
./src/kafka/kafka-admin.sh purge orders.dlq
./src/kafka/kafka-admin.sh leaders
./src/kafka/kafka-admin.sh reassign orders 1,2,3
./src/kafka/kafka-admin.sh peek orders 5
./src/kafka/kafka-admin.sh quota checkout 1024
```

いくつか、単に列挙するよりも説明する価値があるものがあります：

* `offsets-save` は `--reset-offsets --to-current --dry-run --export` です。何も変更せず、`offsets-load` が復元するための CSV を書き出します。グループを移動させる前にこれを一度作成しておくことが、再生（replay）と事故の分かれ目となります。
* `config-set` は `kafka-topics.sh --alter` の代わりに `kafka-configs.sh` を使用します。本書では、前者を設定を変更するための脆弱な方法と呼んでいます。その後の `--describe` 出力では、各値の *synonym* が列挙されますが、これがオーバーライドされた値と継承されたデフォルト値を区別する方法です。
* `reassign` は propose、execute、verify の 3 つのステップがあり、ロールバック計画でもある現在の割り当てをまず出力します。常に `--throttle` (`KAFKA_REASSIGN_THROTTLE`、デフォルト 10MB/s) を設定します。レプリカを移動させる作業は、ネットワークやページキャッシュを、リアルタイムのトラフィックと競合させるためです。`--generate` はレプリカ数をそのまま維持するため、ブローカーのリストはその数と同じか、それ以上に長くある必要があります。reassignment はレプリカを移動させるだけで、決して削除することはありません。
* `unhealthy` は、まず最初に確認すべき 3 つの項目を問いかけます。特に `--at-min-isr-partitions` は興味深く、それらのパーティションはまだ書き込みを受け付けていますが、もう一度障害が発生すると停止します。
* `peek` はコンシューマーグループに join せずに読み取るため、誰のコミット済みオフセットも変更しません。注文データは protobuf なので、値はバイトとして出力されます。

このうち 2 つは参照ではなく、データを変更します：

* `reset` はグループのコミット済みオフセットを移動させます。これは、サービスに replay 機能を持たせなくても、特定の期間の注文を再再生する方法です。グループに生存しているメンバーがいる場合、Kafka は拒否します。メンバーがいると、それらのメンバーがすぐに新しいオフセットで上書きしてしまうためです。ですから、まずコンシューマーを停止してください。
* `partitions` は元に戻すことができず、その後に書き込まれたレコードにのみ影響を与えます。トピックに既に存在する注文は、当時のキーがハッシュされたパーティションにそのまま残るため、一つのキーが 2 つのパーティションにまたがってしまう可能性があります。

`quota` はクライアントのスループットをバイト単位で制限します。これはブローカーがレスポンスを遅延させることで強制されます。クライアント側の `produce-throttle-time-avg` がそれを示します。`kafkaQueueProblems` 機能フラグと併用することで、バックプレッシャーがプロデューサーまで到達する様子を観察する手段となります。

## 信頼性検証

*Kafka: The Definitive Guide* の第7章では、設定を盲信するのではなく、証明することを推奨しています。
`test/kafka-reliability/run-reliability-test.sh` は、Kafka に付属している `VerifiableProducer` と `VerifiableConsumer` を使用してそれを行います。具体的には、独自のトピックを作成し、ブローカーの障害を発生させながら `acks=all` で produce し、ack されたすべてのレコードを再度読み取れるかどうかを確認します。

```sh
make start-kafka-cluster
make run-kafka-reliability-test
```

基本シナリオでは、produce 中にパーティションのリーダーを停止・再起動するため、レプリカ層のブローカーが 3 台必要です。`--scenario none` はベースラインを測定するためのもので、単一ブローカーのデモ環境でも動作します。

## Exactly-once、そしてそれが適用されなくなる境界線

第8章では、このデモで区別して維持すべき2つの要素を分けています。**冪等プロデューサー**は、プロデューサー自身の再試行によって発生する重複を排除します。`checkout` は上記のプロデューサー設定からこれを既に使用しています。これには、開始時のAPI呼び出し1回と、レコードバッチごとに96ビットが追加で消費されます。**トランザクション**は別の機能です。複数のパーティションにまたがる原子的な書き込みを実現し、ゾンビプロデューサーをフェンス（fence）します。これにより、ストリームプロセッサの consume-process-produce 形式において exactly-once を実現します。

両方のコンシューマーは、現在 `isolation.level=read_committed` で読み取っているため、中断された、あるいはまだ進行中のトランザクションによる書き込みは見えません。現在のこのデモでは、トランザクションを使用して produce しているものはないため、`read_committed` コンシューマーは非トランザクションのレコードをそのまま読み取ります。これにより、コストをかけることなく、コミットされていない書き込みに反応してしまう経路を一つ排除できます。

トランザクション自体は、ここではあえて使用していません。第8章において、このデモの2つのコンシューマーはどちらもトランザクションが扱う形式ではないと明示されているためです。

* `accounting` は Kafka から読み取り、Postgres に書き込みます。データベースの行と Kafka オフセットを一つのトランザクションとしてコミットする方法はありません。第8章のアドバイスは、オフセットをデータベース内のデータと一緒に保持するか、at-least-once を受け入れた上で書き込みを冪等にすることです。
* `fraud-detection` は集計を行い、テレメトリを送信します。Kafka の外部で行われる副作用は、exactly-once が扱わない最初の要素として第8章で指摘されています。トランザクションを abort しても、既に送信したものは取り消せません。
* `checkout` は注文を Kafka に書き込むと同時に、自身の状態にも書き込みます。これは第8章において、トランザクションではなく outbox パターンで解決すべき「update-a-database-and-publish」の問題として扱われています。

したがって、第8章で実際に適用されるのは `read_committed` です。トランザクションを有効にすると、exactly-once のように見えて実際にはそうではないという状態になり、これは全く適用しないよりも状況が悪化してしまいます。

## 認証と認可

基本的にブローカーは authorizer なしで PLAINTEXT で待ち受けます。つまり、すべてのクライアントが同じ匿名 principal であり、その中の誰でも `orders` トピックを削除できてしまいます。デモとしては合理的な妥協であり、`compose.kafka-secure.yaml` はそうではない opt-in バージョンです。

```sh
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-secure.yaml up -d

export KAFKA_SASL_MECHANISM=PLAIN KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD=admin-secret
./src/kafka/kafka-admin.sh acls-grant   # サービス別最小権限
./src/kafka/kafka-admin.sh acls
```

このオーバーレイは SASL/PLAIN と `StandardAuthorizer`（KRaft 用の authorizer — `AclAuthorizer` は ACL を ZooKeeper に置いていましたが、現在は廃止されました）を有効にし、3 つの Kafka クライアントそれぞれに自身の principal を与えます。さらに `allow.everyone.if.no.acl.found=false` を設定することで、許可されていない操作はすべて拒否するようにします。その上で、`acls-grant` が各サービスに実際に必要な最小限の権限のみを付与します。`checkout` は `orders` に書き込み、トピックをプロビジョニングするため `Create` と `DescribeConfigs` も必要です。各コンシューマーは自身のグループで `orders` を読み取り、dead letter トピックに書き込みます。

実際に動作しているブローカーで、以下の順序で検証を行いました：

| | 結果 |
| --- | --- |
| 認証情報のないクライアント | エラーは一切なし — SASL ハンドシェイクが完了せず、ツールがタイムアウトまでそのまま待機する |
| `acls-grant` 前の `checkout` | 最初の produce で `TOPIC_AUTHORIZATION_FAILED` |
| `acls-grant` 後の `checkout` | produce が許可される |
| `checkout` が consume を試行 | `Not authorized` — 付与されているのは Write だけで Read ではないため、最小権限が守られている |

この過程で、間違いやすい 3 つのポイントを発見しました：

* **内部リスナーも認証する必要があります。** `CONTROLLER` を PLAINTEXT に設定すると、ブローカーは自身を `User:ANONYMOUS` として登録しますが、authorizer が存在する限り ANONYMOUS には `CLUSTER_ACTION` 権限がないため、クラスター自体が形成されません。`BROKER_REGISTRATION` で `CLUSTER_AUTHORIZATION_FAILED` となり失敗しますが、これはクライアント側の問題のように見えて、実際には異なります。
* **認証情報のないクライアントは、失敗する代わりに停止してしまいます。** 認証が必要であったことを知らせる手段が何もありません。そのため、admin スクリプトは環境変数から認証情報を受け取り、すべてのツールに `--command-config` を渡すようにしています。
* **`SASL_PLAINTEXT` は認証のみを行い暗号化は行わないため**、これらのパスワードは平文でネットワーク上を流れます。本番環境であれば `SASL_SSL` が必要ですが、ブローカーごとに CA と keystore、クライアントごとに truststore が必要になるため、ここではあえて範囲外としました。そのため、このオーバーレイは opt-in 形式になっています。

一つ、記録しておく価値のある非対称な点があります。Java と .NET クライアントは SCRAM メカニズムを独自に実装しているため、設定に `SCRAM-SHA-512` を指定するだけで済みますが、Sarama は SCRAM クライアントを内蔵しておらず、アプリケーション側で直接実装して提供することを期待しています。そのため、Go のプロデューサーは PLAIN のみをサポートしており、このオーバーレイもそれを使用しています。SCRAM は KRaft において別の理由でも手間がかかります。最初の認証情報が、どのクライアントも認証を行う前に既に存在していなければならないため、後から設定するのではなく、ストレージをフォーマットする際に埋め込んでおく必要があるからです。

## 2番目のクラスターへのミラーリング

`compose.kafka-mirror.yaml` は、2番目の単一ブローカークラスターを追加し、MirrorMaker 2 が `orders` と `orders.dlq` をそこへレプリケートします。これは 10 個の active-standby 形式であり、すべての生産と消費は primary で行われ、standby はフェイルオーバーの対象としてのみ存在します。

```sh
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-mirror.yaml up -d
./src/kafka/kafka-mirror.sh status
./src/kafka/kafka-mirror.sh verify
./src/kafka/kafka-mirror.sh failover-offsets accounting
```

ミラーリングされたトピックは、**名前が変更されて**到着します。primary の `orders` は standby では `primary.orders` になります。つまり、元のクラスターのエイリアスが接頭辞として付与されます。これは見た目だけの問題ではありません。これがないと、双方向ミラーリングが同じレコードを永遠に互いに送り戻し続けてしまいます。また、この接頭辞のおかげで、コンシューマーは購読パターンだけでローカルデータとリモートデータのどちらかを選択できます。

オフセットはコピーされる際にそのまま維持されないのですが、ここが注目すべきポイントです。`sync.group.offsets.enabled` を有効にすると、`accounting` グループが standby クラスターの `primary.orders` に対しても現れますが、数値は異なります。

| パーティション | primary でコミットされた値 | standby に変換された値 |
| --- | --- | --- |
| 0 | 8 | 8 |
| 1 | 10 | 10 |
| 2 | 7 | **1** |
| 3 | 0 | 0 |

ミラーリングされたトピックは MirrorMaker が書き込んだものであるため、N 番目のレコードが異なるオフセットにあります。standby にあるのは翻訳された値です。そのため、フェイルオーバーするコンシューマーは、停止した地点に正確ではなく、その*近く*から再開します。これが、フェイルオーバー計画においてある程度の再処理を許容しなければならない理由であり、この章で「データ損失なし」と「重複なし」を別々の約束として扱っている理由です。後者だけは保証されません。

ここで、時間を浪費させる2つのデフォルト値を明示的に設定しました。

* **`replication.factor` のデフォルト値は 2 です。** MirrorMaker がターゲットに作成するすべてのトピックに適用されるため、単一ブローカーの standby では、すべての作成が `InvalidReplicationFactorException` で失敗します。そして、heartbeat と checkpoint トピックだけがエラー名に表示されるため、まるでそれらだけの問題であるかのように見えてしまいます。
* **`refresh.topics.interval.seconds` のデフォルト値は 10 分です。** MirrorMaker が開始された後に作成されたトピックは、その時までミラーリングされませんが、この沈黙を説明するログは全くありません。このデモのトピックはチェックアウトの開始時にプロビジョニングされるため、これは例外的なケースではなく一般的なケースです。確認すべき行は、コネクタ自身の `replicating N topic-partitions primary->standby: [...]` であり、何が決定されたのかを正確に列挙してくれます。

## Kafka Connect、そしてこのデモに含まれていない理由

第9章はKafkaと他のシステムの間でデータを移動させることに関する章であり、その章自体の基準こそが、ここでKafka Connectを使用していない理由です。Connectは、片方のエンドポイントのコードを所有していない場合（データベース、オブジェクトストア、検索インデックスなど）に真価を発揮します。そうすることで、コネクタと設定が、本来であれば直接作成し運用しなければならなかったアプリケーションの代わりを務めるからです。このデモでは、すべてのホップの両端をすべて所有しています。`checkout`は自身が作成した注文を`produce`し、`accounting`と`fraud-detection`は独自のビジネスロジックを持つサービスです。これは、本章が一般的なプロデューサー・コンシューマーAPIを対象としているケースにあたります。

Connectワーカーを追加することは、デモにサービスをもう一つ追加することでもありますが、`AGENTS.md`では、それについてはまずメンテナーと合意するようにと記されています。この章で実際に適用されている部分は、すでにパイプラインに含まれており、このドキュメントに名前が記載されています。偶然ではなくJSONではないスキーマ（`pb/demo.proto`を通じたprotobuf）、単にロギングするだけでなく処理されるエラー（前述のリトライとdead letterパス）、そして再起動時に最初からreplayするのではなく、続きから進めることを可能にするオフセット管理です。

## レプリカ構成の Kafka で実行する

デフォルトのデモは単一のブローカーで動作するため、パーティションあたりのレプリカを一つしか持つことができません。この場合、`acks=all` は `acks=1` と同等になり、ラックアウェアネスも選択対象がありません。上記の構成は、単一ブローカーのトポロジが許容する範囲内でのみ durable（耐久性）が確保されます。

`replication.factor=3` と `min.insync.replicas=2` を実習するには、3つのラックにブローカーを3台稼働させる、レプリカ構成の Kafka レイヤー上でデモを起動してください。

```sh
make start-kafka-cluster
```

または

```sh
docker compose -f compose.yaml -f compose.full.yaml \
  -f compose.kafka-cluster.yaml up
```

デモ全体で、メモリが約 1.2GB 追加で必要になります。この構成であれば、ブローカーを1台失ってもトピックへの書き込みは継続でき、2台失った場合は、静かに注文をドロップする代わりに読み取り専用になります。

## ストリーム処理ラボ

プロデューサー・コンシューマー API の枠を超えた *Mastering Kafka Streams and ksqlDB* の各章は、同じ `orders` トピックを読み込む個別の opt-in ラボとして扱われます。具体的には、6つの Kafka Streams トポロジ（2〜7章）と ksqlDB スクリプト集（8〜12章）で構成されており、各実習では実行する前に、その実習で何を学べるのかが説明されています。

```sh
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml up -d
./src/kafka/streams-lab.sh topics
./src/kafka/streams-lab.sh seed catalog
./src/kafka/streams-lab.sh run stateless
```

[`STREAM-PROCESSING-LAB.md`](STREAM-PROCESSING-LAB.md) を参照してください。このラボはデモの内容を一切変更しません。用意されているのは compose オーバーレイ のセットとスクリプトのみであり、これらを使用しない限り、デモはそのままの状態で動作します。

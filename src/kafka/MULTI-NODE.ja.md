<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->

# マルチノード — 3台のマシン上に3つのブローカー

[`compose.kafka-cluster.yaml`](../../compose.kafka-cluster.yaml) は、**1つのホスト上で1つのComposeプロジェクトとして**3つのブローカーを実行します。`kafka`、`kafka-2`、`kafka-3` という名前はComposeネットワーク上で解決されるため、通信は物理的なネットワークを介しません。これだけでもレプリケーション、ISR、リーダーの移動を確認するには十分ですが、これら3つのブローカーはカーネル、ページキャッシュ、およびディスクを共有しています。

もう一つの構成であるオーバーレイは、**1ノードにつき1ブローカー、それぞれが独自のComposeプロジェクト**として動作します。これまで「無料（コストなし）」だった3つの要素が、明示的なものになります。

| 以前（無料だったもの） | マルチノード |
| --- | --- |
| アドレス | このブローカーは、他のブローカーがアクセスするためのアドレスをアドバタイズする必要がある |
| アイデンティティ | トラフィックがネットワークを通過するため、認証（SASL）が必要になる |
| 信頼 | このブローカーがそのアドレスであることを証明するもの（証明書のSAN）が必要になる |

## Once, anywhere

```shell
./src/kafka/multinode-certs.sh \
    1:kafka1.example.com:10.0.0.11 \
    2:kafka2.example.com:10.0.0.12 \
    3:kafka3.example.com:10.0.0.13
```

各引数は `nodeid:advertised-name:ip` の形式です。advertised-name は、**他のブローカーやクライアントが実際に接続（dial）する名前**です。そのため、この名前が証明書の SAN に設定されます。

git の ignore 対象である `secrets/kafka-multinode/` 内の構成は以下の通りです。

| ファイル | 配置先 |
| --- | --- |
| `ca-cert`, `ca-key` | 配置不要。このスクリプトのみで使用します |
| `truststore.jks` | すべてのブローカーおよびすべてのクライアント |
| `node<N>/keystore.jks` | **そのノードのみ。** 他のノードでは SAN が一致しなくなります |
| `node<N>/.env.node` | そのノードの設定用。そのままコピーして使用できます |

スクリプトの最後には、**すべてのノードで共有する必要がある** 2 つの値が表示されます：
`KAFKA_QUORUM_VOTERS` と `KAFKA_CLUSTER_ID` です。これらを各 `.env.node` に記述してください。

## 各ノードにて

```shell
# 1. the repository, secrets/kafka-multinode/node<N>/ and .env.node on this node
./src/kafka/multinode.sh check          # before starting anything

# 2. the broker, and only the broker
docker compose --env-file .env --env-file .env.node \
    -f compose.yaml -f compose.full.yaml -f compose.kafka-multinode.yaml \
    up -d kafka

# 3. once all three are up
./src/kafka/multinode.sh status
```

以下に挙げる落とし穴はすべて「静かな」種類であるため、まず最初に `check` を実行します。これらを見逃すと、ログを遡って確認するまで気づくことができません。

`check` では、必要な設定がなされているか、`KAFKA_CLUSTER_ID` が 22 文字であるか、**`KAFKA_BIND_IP` がこのホストが実際に保持しているアドレスであるか**、投票者リスト（voter list）にこのノードが自身の名前で登録されているか、キーストアとトラストストアが読み取り可能か、**証明書の SAN にアドバタイズされた名前が含まれているか**、そして他のノードが 9092 および 9093 ポートで応答するかどうかを確認します。

## これが静かに失敗するパターン

**誤った `.env.node` をホストにコピーしてしまう。** すべてが正しく見えますが、2つのブローカーが同じ ID を主張してしまいます。これはマルチノード構成で最もよくあるミスであり、`check` が `KAFKA_BIND_IP` をこのホストの実アドレスと比較する理由でもあります。

**`KAFKA_LISTENERS` と `KAFKA_ADVERTISED_LISTENERS` を同一のものとして扱う。** 前者はコンテナの**内部**でバインドするもの (`0.0.0.0`) であり、後者は**他のノードが接続する**ためのものです。誰も解決できない名前をアドバタイズするブローカーは、クォーラムには参加しますが、誰も利用できないメタデータを配布することになります。

**`KAFKA_BIND_IP` と `DOCKER_BIND_IP` を混同する。** 他のブローカーは 9092 と 9093 に到達できる必要があるため、**これら2つのポート**をループバックに留めておくことはできません。しかし、だからといって `DOCKER_BIND_IP=0.0.0.0` を設定すべきではありません。そうすると、Postgres、Valkey、OpenSearch、そして Envoy の管理ポートまでもが一緒に公開されてしまいます。そのため、ブローカー自身のポート用に個別の変数を用意しています。

**CONTROLLER リスナーの認証を未設定のままにする。** ブローカーは自身を `User:ANONYMOUS` として登録します。オーソライザーが存在するようになった瞬間、ANONYMOUS には `CLUSTER_ACTION` がないため、**クラスターが全く形成できなくなります**。これは `BROKER_REGISTRATION` 時の `CLUSTER_AUTHORIZATION_FAILED` として失敗しますが、クライアント側の問題のように見えてしまいます。

**SAN（Subject Alternative Name）にアドバタイズされた名前が含まれていない証明書。** Kafka はデフォルトでホスト名を検証します (`ssl.endpoint.identification.algorithm=https`)。接続先のアドレスがリストされていない SAN は、名前の不一致ではなく、**ハンドシェイクの失敗**として報告されます。CA が署名時に `-extfile` を使って SAN を再適用する必要があるのもこのためであり、`multinode-certs.sh` もそのように処理しています。

**データをコンテナ内に保持してしまう。** シングルホストのデモでは、ブローカーのログをコンテナのファイルシステムに置いています。これなら再作成してもトピックが消えるだけで済みますが、ここではこのブローカーが担当していたクラスター内のシェアを失うことになり、他の2つのノードがすべてをレプリケートし直さなければなりません。そのため、名前付きボリュームを使用します。

**ホストのファイアウォールを信頼してしまう。** Docker が公開するポートは ufw や firewalld ではフィルタリングされません。なぜなら、Docker の iptables チェーンが先に実行されるからです。9092 と 9093 はプライベートアドレスにバインドし、ホストの**外部**にあるセキュリティグループや VPC ルールでフィルタリングしてください。

## まだ接続されていないもの — デモの3つのクライアント

ブローカーは現在 SASL_SSL を必要とするため、現時点でこのクラスターと通信できるのは **CLI とラボ用ツール** (`kafka-admin.sh`, `multinode.sh`) のみです。デモの `checkout`、`accounting`、`fraud-detection` は SASL は認識していますが、TLS は認識していません。それぞれに以下の対応が必要です。

| サービス | クライアント | 不足しているもの |
| --- | --- | --- |
| `checkout` | Sarama (Go) | CA を保持する `tls.Config` と SASL_SSL |
| `accounting` | Confluent .NET | `SslCaLocation`、`SecurityProtocol=SaslSsl` |
| `fraud-detection` | Kafka Java | `ssl.truststore.location` とそのパスワード |

そのため、選択肢は2つあります。デモのサービスを単一ホストのブローカーに残したまま、CLI やラボからマルチノードクラスターを使用するか、あるいは3つのクライアントに TLS を組み込むかです。後者は別の作業として残してあります。

## 検証内容

このドキュメントが作成された環境には Docker デーモンが存在しないため、**クラスターは起動していません**。そのため、ここには測定値は含まれておらず、以下の項目について「確認できたこと」と「確認できなかったこと」を記載しています。

| 検証済み | 方法 |
| --- | --- |
| 証明書の内容 | `multinode-certs.sh` を実行しました。各ノードの SAN は異なり、`DNSName` と `IPAddress` の両方を持っています。チェーンの長さは 2 で、`openssl verify` によって CA に対する 3 つすべてが承認されます。 |
| `KAFKA_CLUSTER_ID` の長さ | 22 文字（最初の実装では 18 文字でしたが、修正済みです） |
| compose ファイル | `docker compose config` により、ポートが `KAFKA_BIND_IP` に解決され、広告用アドレス（advertised address）とバインド用アドレス（bound address）が区別され、シークレットが読み取り専用でマウントされます。 |
| スクリプトの構文 | `sh -n` および `multinode.sh plan` を実際に実行しました。 |

| 未検証 | 理由 |
| --- | --- |
| クラスターの形成、クォーラム、レプリケーション | Docker がないため |
| SASL_SSL ハンドシェイク | 同上 |
| `multinode.sh check` および `status` 内の Docker パス | 同上 |

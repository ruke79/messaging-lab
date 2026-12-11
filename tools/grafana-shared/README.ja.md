<!-- SPDX-License-Identifier: Apache-2.0 -->
<!-- markdownlint-disable MD013 -->
<!-- Line length is off for this file only. The English original wraps
     at 80 columns, which works because English breaks at spaces.
     Japanese prose has none, so wrapping it mechanically would put
     the breaks mid-phrase. -->
<!-- これは保存用のコピーです。作業用コピーは、このプロジェクトに属しているのではなく、マシン上のすべてのプロジェクトで共有されているため、リポジトリの外に存在します。 -->

# 1つのGrafanaで、多くのプロジェクトを管理する

プロジェクトごとにGrafanaを用意するということは、プロジェクトごとにGrafanaを構築することを意味します。つまり、ダッシュボード、ポート、ログイン情報がそれぞれ分離され、2つのプロジェクトを同時に確認する方法もありません。この方法では、インスタンスを1つだけ実行し、各プロジェクトがそのプロジェクト固有の情報（データソース、任意でダッシュボード、およびサービスが所属するDockerネットワーク名）のみを提供できるようにします。

```shell
./grafana-shared.sh status     # is Grafana here at all, and what is registered
./grafana-shared.sh up         # create or start it
./grafana-shared.sh add ...    # register a project
```

## 最初にチェックされる内容

`status` と `up` は、処理を開始する前に 2 つの場所で Grafana を探します。

* **パッケージインストール** — `PATH` 上の `grafana-server`、または `/etc/grafana` です。これらが存在する場合、`up` はコンテナの起動を拒否します。これは、両方がポート 3000 をバインドしようとして、一方が失敗するためです。代わりに `/etc/grafana/provisioning` へプロビジョニングを行ってください。
* **共有コンテナ** — `grafana-shared` です。存在する場合は起動し、すでに実行中の場合は何も行いません。`up` は何度実行しても安全です。

どちらも見つからない場合、`up` はコンテナを作成します。イメージは `grafana/grafana:13.1.0` を使用し、専用のネットワークとボリュームを作成します。再起動後も維持されるよう `--restart unless-stopped` を設定し、このディレクトリの `provisioning/` を読み取り専用でマウントします。

すべては環境変数によって上書き可能です。例えば `GRAFANA_SHARED_PORT`、`GRAFANA_SHARED_IMAGE`、`GRAFANA_SHARED_ADMIN_PASSWORD` などがあります。

## ポート

`up` は、ポートをバインドする前にそのポートを確認します。これは、ソケットではなくコンテナ名という有用な回答を得るために、カーネルではなくまず Docker に問い合わせるためです。

```console
$ ./grafana-shared.sh up
port 3000 is already published by container 'port-squatter'.
using port 3001 instead. Pin one with --port or GRAFANA_SHARED_PORT.
grafana-shared is running on http://localhost:3001
```

ポートを固定（Pin）した場合、衝突は回避策ではなくエラーとなります。固定されたポートは、そのポートが重要であることを示す宣言だからです。

```console
$ ./grafana-shared.sh up --port 3000
port 3000 is already published by container 'port-squatter'.
refusing to start on a port that is taken; pick another with --port
```

コンテナが存在すると、公開されたポートは固定されます。そのため、`up` は要求されたポートではなく実際のポートを報告し、その変更方法を提示します。

```console
$ ./grafana-shared.sh up --port 3005
grafana-shared is running on http://localhost:3001
note: you asked for 3005 but the container publishes 3001.
Recreate it to change that: docker rm -f grafana-shared && ./grafana-shared.sh up --port 3005
```

`status` も、何かが作成される前であれば同様の内容を報告します。

このリポジトリ自身のデモについて、注意しておくべき点があります。それは、**ポート 3000 は使用しない**ということです。その compose ファイルでは、Grafana が `ports: ["3000"]` という単一の値で公開されています。これは Docker に対して、*ランダムな*ホストポート上のコンテナポート 3000 を要求することを意味します。つまり、デモの Grafana には直接ではなく、フロントエンドプロキシ経由の `/grafana/` でアクセスすることになります。`prometheus` (9090) と `frontend-proxy` (8080, 10000) は固定されています。RabbitMQ プロジェクトは 5672, 15672, 15692, 16686, 8080 を公開しており、その中に 3000 は含まれていません。

## プロジェクト独自の Grafana を置き換える

すでに独自の Grafana を実行しているプロジェクトには、すでにプロビジョニングツリーが存在します。
それを採用することで、そのプロジェクトは独自のインスタンスを必要としなくなります。

```shell
./grafana-shared.sh add opentelemetry-demo \
    --from-provisioning ~/opentelemetry-demo/src/grafana/provisioning \
    --network opentelemetry-demo
```

そのツリー内にあるすべてのデータソースファイルはこのプロジェクトの 1 つのファイルにマージされ、ダッシュボードはコピーされた上で、そのコピーを指すプロバイダーが付与されます。採用されたプロバイダーは、そのパスがプロジェクト独自のコンテナ内にしか存在しないため、再利用することはできません。このマシンで実行したところ、デモの 3 つのデータソースと 10 個のダッシュボードが、プロジェクト名のフォルダへと移動しました。

その後、デモ独自の Grafana を停止するには、スケールダウンしてプロキシの向き先を共有インスタンスに変更します。

```shell
docker compose -f compose.yaml -f compose.full.yaml -f compose.observability.yaml \
    up -d --scale grafana=0
# and, so that /grafana/ still resolves, run with GRAFANA_HOST=grafana-shared
```

プロキシは環境変数から `${GRAFANA_HOST}` と `${GRAFANA_PORT}` を読み取るため、共有コンテナに向けることはパッチを当てるのではなく、変数の変更で済みます。この部分は、Compose ファイルを実行した結果からではなく、ファイルを読み取って記述されています。これは、このビルドを行ったマシン上でデモのイメージをプルすることができなかったためです。

## プロジェクトの登録

プロジェクトの内容（記述量）が増える順に、3つの方法があります。

**インライン形式**: データソースが1つか2つしかなく、ダッシュボードも存在しないプロジェクトの場合に使用します。

```shell
./grafana-shared.sh add kafka-labs \
    --network opentelemetry-demo \
    --datasource "prometheus=prometheus=http://prometheus:9090" \
    --datasource "jaeger=jaeger=http://jaeger:16686"
```

**ディレクトリから**: プロジェクトに、実際の構成が必要なダッシュボードやデータソースが含まれている場合に使用します。

```shell
./grafana-shared.sh add rabbitmq \
    --project-dir /home/user/rabbitmq-order-pipeline \
    --from examples/rabbitmq-order-pipeline
```

このディレクトリには、Grafana独自のプロビジョニング形式である `datasources.yaml` と、オプションで `dashboards/*.json` を含めます。新しい仕組みを導入する必要はありません。これらはGrafanaがすでに理解できるファイルであるため、すでにこれらのファイルが存在するプロジェクトであれば、そのまま登録できます。

**プロジェクト自体から**: プロジェクトが定まった後、これらのファイルを配置する場所です。

```shell
./grafana-shared.sh add rabbitmq --project-dir /home/user/rabbitmq-order-pipeline
# reads /home/user/rabbitmq-order-pipeline/grafana/{datasources.yaml,dashboards/}
```

`--project-dir` は、Docker ネットワークの名前を Compose が命名する形式である `<directory>_default` と推測します。Compose ファイルで別の名前が付けられている場合は、`--network` を明示的に指定してください。例えば、OpenTelemetry demo のネットワーク名は単に `opentelemetry-demo` です。

同じプロジェクトに対して `add` を再実行すると、そのプロジェクトのファイルは置き換えられますが、他のプロジェクトには影響を与えません。各プロジェクトは、プロジェクト名と同じ名前のデータソースファイル1つとダッシュボードフォルダ1つを正確に所有しているため、マージの必要も衝突の心配もありません。

## ネットワークに関する実際の記述

`http://prometheus:9090` のようなデータソース URL は、Grafana コンテナが `prometheus` と同じ Docker ネットワーク上に存在する場合にのみ解決されます。`add` で接続し、後で `attach` を使ってすべてを再接続します。

```shell
./grafana-shared.sh attach
```

これが重要なのは、エラーが静かに発生するためです。Grafana が解決できない名前を指しているデータソースは、不満を漏らすことなく保存されますが、パネルがそれをクエリしたときに初めて失敗します。これは Grafana の問題のように見えますが、実際にはネットワークの問題です。プロジェクトのネットワークがまだ存在しない場合、`add` は次のように通知します。

```text
rabbitmq: network rabbitmq-order-pipeline_default does not exist yet (project not started?)
```

プロジェクトを起動して `attach` を実行すれば、データソースは動作し始めます。再登録の必要はありません。

## プロジェクトの削除

```shell
./grafana-shared.sh remove rabbitmq
```

これにより、ファイルが削除され、ネットワークが切断されます。**さらに**、Grafana の API を通じてデータソースとダッシュボードフォルダも削除されます。最後のステップは冗長なものではありません。Grafana のプロビジョニングは「これらが確実に存在することを確認する」という仕組みであり、「これら以外には存在しないこと」を保証するものではないため、ファイルが削除されただけのデータソースはデータベース内に残り続け、動作し続けてしまうからです。ファイルだけを削除してしまうと、定義の所在が誰にもわからないまま、動作し続けるデータソースが残ってしまうことになります。

## 再起動なしで変更を適用する

```shell
./grafana-shared.sh reload
```

`add` と `remove` では、すでにこの処理が行われています。Grafana の provisioning reload エンドポイントを呼び出すため、1つのプロジェクトを追加しても、同じインスタンスを共有している他のすべてのプロジェクトのダッシュボードが中断されることはありません。再起動でも動作はしますが、必要以上に負荷がかかってしまいます。

## レイアウト

```text
grafana-shared.sh              the script
provisioning/
  datasources/<project>.yaml   one file per project, replaced on re-add
  dashboards/<project>.yaml    the provider, generated
  dashboards/<project>/*.json  the dashboards themselves
projects/<project>.conf        which networks that project needs
examples/                      ready-made parameters for two real projects
```

`provisioning/` は信頼できる唯一の情報源（source of truth）であり、プレーンなディレクトリです。これはコミットしたり、別のマシンにコピーしたり、手動で編集したりすることができ、`reload` によってその変更が反映されます。

## 検証済み

このマシン上の Grafana 13.1.0 を対象に検証を行いました：

* `up` を実行してコンテナを作成し、ステータスが healthy であることを確認しました。
* Prometheus データソースとしてインラインでプロジェクトを登録しました。データソースのヘルスチェックが `Successfully queried the Prometheus API` を返したため、単にレコードが保存されただけでなく、ネットワークのアタッチも成功していることが証明されました。
* ディレクトリからプロジェクトを登録しました。2 つのデータソースと 1 つのダッシュボードが、プロジェクト名と同じ名前の Grafana フォルダ内に表示されることを確認しました。
* プロジェクトの起動前に登録を試みた場合はネットワーク不足が報告されましたが、プロジェクトの起動後に `attach` を実行したところ、接続され、Postgres データソースが `Database Connection OK` を返しました。
* `remove` を実行した際、データソースが残らないことを確認しました（API による削除機能が追加される前の初回試行では、データソースが残っていました）。
* 3000 番ポートを使用している別のコンテナがある状態で `up` を実行すると、どのコンテナがそのポートを使用しているかが報告され、3001 番ポートで起動しました。また、`up --port 3000` を実行した場合は拒否され、既存のコンテナに対して `up --port 3005` を実行した場合は、実際に公開されているポートが報告されました。
* デモ自身のツリーに対して `--from-provisioning` を使用したところ、3 つのデータソースと 10 個のダッシュボードが、プロジェクト名と同じ名前のフォルダに取り込まれました。

# IK 分词与菜品异步同步作业

本项目包含完整的 Java 同步服务：**MySQL 菜品与 outbox 同事务提交 → 后台发布 RocketMQ → 真实消费者读取 MySQL 最新菜品 → Elasticsearch 按 ID 写入**。同步索引 `dish_sync` 的 `name` 使用 `ik_max_word` 建索引、`ik_smart` 搜索，与 IK 分词实验衔接。实际运行结论以保存的接口响应、MySQL/MQ/ES 记录和截图为准。

## 版本与前提

- Java 21、Maven 3.9.x、Spring Boot 2.7.18、RocketMQ Spring 2.3.4（client 5.3.2）。
- MySQL 8.4，Connector/J 8.4.0；本服务使用真实 MySQL 和 InnoDB，不使用内存数据库替代。
- Elasticsearch 8.17.0，IK 插件必须匹配该版本。先完成 IK 安装、词典配置及必要重启，再启动 Java。
- 现有实验 NameServer：`172.30.82.11:9876`，Broker：`172.30.82.12:10911`。服务进程必须能到达 Broker 向 NameServer 注册的实际地址。
- 新 ES：`172.30.82.21:9200`；MySQL：`172.30.82.22:3306`。这些是同一实验 Docker 网络内的地址；本机外部 ES `19200`、MySQL `13306` 仅作管理，不能替代应用所在网络可达的地址。

Java 21 与 Boot 2.7.18 作为本课程演示的兼容组合使用；这是隔离的课程实验，不是生产部署方案。

MySQL 需预先创建独立数据库：

```sql
CREATE DATABASE dish_sync_lab CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
```

应用通过 `schema.sql` 自动创建 `dish`、`sync_outbox`、`sync_consume_attempt` 三表，不清空已有表。实验 MySQL 使用临时存储时，停止清理后会丢失数据；更换实验环境应使用新的 Topic/组/运行 ID，避免旧 MQ 消息引用已经丢失的数据。

启动时，`EsGateway` 先创建或核对 `dish_sync` 的 IK Mapping，再允许依赖它的消费者启动。索引包含 `id:keyword`、`name:text`、`category:keyword`、`price:double`、`sales:integer`、`status:keyword`、`version:long`。缺少 IK 或现有字段映射不兼容时启动失败，不自动改为 standard 分析器。现有索引只补充兼容的 Mapping，不删除数据。

## IK安装与词典实验

Compose连接已有课程RocketMQ网络 `rocketmq-lab-20261128_rocketmq`，其网段为172.30.82.0/24；实验ES/MySQL分别占用.21/.22。先按[既有RocketMQ部署作业](https://github.com/ZhiShan717/rocketmq-compose-local-lab)启动NameServer和Broker，确认这些地址未被其他容器占用，再启动本项目。其他机器应按实际MQ网络同步调整Compose外部网络、静态地址和应用环境变量。

```bash
docker compose up -d elasticsearch mysql
bash scripts/install_ik.sh install
docker compose up -d kibana
python3 scripts/verify_ik.py baseline --output 验证日志/ik-baseline.json
```

在本机Kibana `http://localhost:15601/app/dev_tools` 依次粘贴 `requests/01_默认词典_ik_smart.http` 和 `02_默认词典_ik_max_word.http`，运行并截图，再加载扩展词典：

```bash
bash scripts/install_ik.sh dictionary
python3 scripts/verify_ik.py custom --output 验证日志/ik-custom.json
```

再执行requests/03、04并截图。安装脚本从官方固定8.17.0地址下载并校验SHA-256；官方主词典保持原样，`config/custom.dic`仅增加“螺蛳粉”，XML的ext_dict指向该文件。本次默认两种模式都得到“螺蛳、粉”；扩展后ik_smart为“螺蛳粉”，ik_max_word为“螺蛳粉、螺蛳、粉”。宫保鸡丁在两种模式下本次均为“宫保、鸡丁”。同一短词在两种模式中可能得到相同结果，max_word保留更细词项也属正常行为。

本次五张PNG位于 `截图/题一_IK分词与词典`（4张）和 `截图/题二_异步同步`（1张）。每图均有可见文字、完整请求响应和原始JSON，`截图文字汇总.txt`汇总全部转录。上传栏要求的四张IK图均已提供。

ES数据和IK安装文件保存在本实验容器可写层中，`docker restart`可保留；`docker compose down`会删除ES容器及其数据/插件。MySQL使用tmpfs，停止后实验数据丢失。实验完成后已清理本次运行容器和构建缓存；源码、证据和Git保留。复现时从上述安装步骤重建，勿删除其他作业数据或对共享MQ执行down/prune。

## 配置和运行

在可访问实验容器网络的 WSL 终端中运行，密码仅从环境读取：

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
export MAVEN_BIN=/mnt/d/maven/apache-maven-3.9.9-bin/apache-maven-3.9.9/bin/mvn
export MAVEN_SETTINGS="$PWD/scripts/maven-settings.xml"
export MAVEN_LOCAL_REPO=/tmp/ik-dish-sync-maven
export MYSQL_HOST=172.30.82.22 MYSQL_PORT=3306 MYSQL_DATABASE=dish_sync_lab
export MYSQL_USER=root MYSQL_PASSWORD='rootdemo20261211'
export ES_URL=http://172.30.82.21:9200 ES_INDEX=dish_sync
export MQ_NAMESRV=172.30.82.11:9876
export MQ_TOPIC=DishSyncLab20261211_R1
export MQ_PRODUCER_GROUP=DishSyncProducer20261211_R1
export MQ_CONSUMER_GROUP=DishSyncConsumer20261211_R1
export APP_PORT=18086
bash scripts/create_topic.sh
bash scripts/run.sh
```

先用 `create_topic.sh` 准备本次明确指定的 Topic，再启动 Java。脚本在已有 Broker 容器中以 UID 3000 和小堆 JVM 运行 MQAdmin：先读取 NameServer 的 Topic 列表；读取失败则停止，已有同名 Topic 时只查询路由并跳过创建，不修改其配置；不存在时只为 `MQ_TOPIC` 创建一个 4 读队列/4 写队列的 Topic，再读取路由核验。脚本没有删除操作，不调整其他 Topic。

`MQ_TOPIC`、`MQ_NAMESRV` 与应用使用同一组环境变量；Broker 地址可用 `MQ_BROKER_ADDR` 覆盖（默认 `172.30.82.12:10911`），容器名可用 `MQ_BROKER_CONTAINER` 覆盖（默认 `rocketmq-lab-20261128-broker-1`），容器内 RocketMQ 目录可用 `MQ_HOME` 覆盖（默认 `/home/rocketmq/rocketmq-5.3.2`）。新一轮独立实验应同时更换 Topic、生产者组、消费者组和下方验证命令的 `--run-id`，避免旧消息与新数据库混用。

`run.sh` 在项目目录构建 `target/app.jar` 后以前台 Java 进程运行。它同时传递 Maven `-s` 和 `-gs`，支持上述 Maven 路径、镜像配置和本地仓库覆盖。Topic 应由实验管理员在实际 Broker 中预创建，组名和 Topic 与其他作业隔离。重新开终端执行工具时也需设置 `JAVA_HOME/PATH`；Python 验证工具本身仅用 Python 3.9+ 标准库。

| 配置 | 默认值 |
| --- | --- |
| APP_PORT | 18086 |
| MYSQL_HOST / MYSQL_PORT / MYSQL_DATABASE | 172.30.82.22 / 3306 / dish_sync_lab |
| MYSQL_USER / MYSQL_PASSWORD | root / 必须由环境提供 |
| ES_URL / ES_INDEX | http://172.30.82.21:9200 / dish_sync |
| MQ_NAMESRV | 172.30.82.11:9876 |
| MQ_TOPIC | DishSyncLab20261211_R1 |
| MQ_PRODUCER_GROUP / MQ_CONSUMER_GROUP | DishSyncProducer20261211_R1 / DishSyncConsumer20261211_R1 |
| OUTBOX_DELAY_MS | 1000 |

## HTTP 接口

菜品 ID 为 1–64 个 ASCII 字母、数字、`_` 或 `-`；MySQL ID 使用 ascii_bin，保持与 ES 文档 ID 一致的大小写语义。请求中的五个字段都必须提供，价格非负且最多两位小数，销量为非负整数。

| 方法与路径 | 功能 |
| --- | --- |
| GET `/api/health` | 应用响应及真实 MySQL `SELECT 1`，不将其当作端到端同步成功证明 |
| POST `/api/dishes/{id}` | 新增，初始 version=1；返回 HTTP 201 和 `{dish,eventId}` |
| PUT `/api/dishes/{id}` | 按 ID 修改全部五字段，行锁保护 version+1；返回 `{dish,eventId}` |
| GET `/api/dishes/{id}` | MySQL 当前菜品；不存在返回 404 |
| GET `/api/dishes/{id}/state` | MySQL 菜品、该 ID 的全部 outbox、真实消费者尝试和 ES 实际响应 |

```bash
curl -sS -X POST http://127.0.0.1:18086/api/dishes/example-1 \
  -H 'Content-Type: application/json' \
  -d '{"name":"宫保鸡丁","category":"川菜","price":28.5,"sales":100,"status":"可售"}'
curl -sS http://127.0.0.1:18086/api/dishes/example-1/state
```

state 的 `dish` 来自 MySQL；`outbox` 包含 `eventId/dishVersion/status/attempts/msgId` 等字段；`attempts` 包含 `source=MQ`、`msgId`、`eventId`、`reconsumeTimes`、`dbVersion`、`esHttpStatus`、`outcome`、真实队列位置和时间。`es` 为 `{httpStatus,body}`，内部保留 ES 的 `_source/_version/found`，ES 404 不会伪装成已同步。

## 提交、发布和消费语义

`DishService` 的公共写方法通过 Spring `@Transactional` 代理执行：先以 `SELECT ... FOR UPDATE` 读取目标，已有行的更新受行锁保护；并发新增由主键约束保护。新增或更新菜品后写入唯一 `(dish_id,dish_version)` 的 outbox，任一步失败会整体回滚。写接口不直接发送 MQ，也不在提交前调用消费者。

单个后台调度线程使用 READ_COMMITTED 查询已提交且到期的 PENDING。只有真实 `syncSend` 返回 SEND_OK 才标记 SENT；发送失败会记录错误、累加尝试次数并延后重试。SENT 的含义是发布器收到 Broker 成功确认，不能据此宣称 ES 已应用。若发送已成功但更新 SENT 前进程失败，后续可能重复发布，因此消费端仍须幂等。

真实 `RocketMQListener<MessageExt>` 每次回调重新查询 MySQL 最新菜品，不直接使用可能过时的事件载荷覆盖索引。ES 写请求为 `PUT /dish_sync/_doc/{id}?version=N&version_type=external_gte&refresh=wait_for`：相同 ID/版本使用确定的最新 MySQL 内容重复写入；较旧版本不能覆盖已写入的新版本。只有明确的版本冲突 409 记录为 STALE_SKIPPED；其他非 2xx，包括真实写阻断 403，记录 FAILED 后抛出异常交给 RocketMQ 重投，不吞失败。成功记录为 APPLIED。

本例仅运行一个 outbox 发布器，未实现多个发布器之间的领取租约；不声称恰好一次投递。数据库版本是此专用 ES 索引的唯一版本来源，演示期间不要人工覆盖同一 ID。示例不实现删除、自动补全全部历史数据或生产级故障切换。MySQL 与 ES 之间存在异步延迟，调用方需读取真实同步状态。

## 四阶段真实验证

依次执行，四阶段使用同一 `--run-id`；首次运行确保对应 ID 不存在。工具只调用本应用 API，不修改 ES settings。JSON 文件记录实际 HTTP 请求、响应及消费者状态，任何断言失败均返回非零并保留失败证据。

```bash
python3 scripts/verify_lab.py create --run-id 20261211_R1 \
  --output 验证日志/01-create-result.json
python3 scripts/verify_lab.py update --run-id 20261211_R1 \
  --output 验证日志/02-update-result.json
```

前两阶段分别只写一次：创建 `SYNC-20261211_R1` 的 v1 宫保鸡丁，等待真实 MQ 消费及 ES 可见；再更新为 v2 香辣鸡丁，检查 MySQL/ES 全字段和外部版本一致。

在本次独立实验索引上设置写保护（只操作dish_sync），保持应用和Broker运行，再执行：

```bash
curl --noproxy=127.0.0.1 -sS -X PUT http://127.0.0.1:19200/dish_sync/_settings \
  -H 'Content-Type: application/json' -d '{"index.blocks.write":true}'
python3 scripts/verify_lab.py fail --run-id 20261211_R1 \
  --output 验证日志/03-failure-result.json
```

这一阶段只新增一次 `RETRY-20261211_R1`，检查 MySQL 已提交、唯一 outbox 已 SENT 且发送尝试为 1、真实消费者收到 ES 403、ES 尚无文档。工具没有应用内模拟失败开关。

随后移除实际ES写阻断，再执行只读等待阶段：

```bash
curl --noproxy=127.0.0.1 -sS -X PUT http://127.0.0.1:19200/dish_sync/_settings \
  -H 'Content-Type: application/json' -d '{"index.blocks.write":false}'
python3 scripts/verify_lab.py retry --run-id 20261211_R1 --timeout 120 \
  --output 验证日志/04-retry-result.json
```

retry 阶段只发 GET，不再次提交菜品或发送消息。它要求失败/成功回调具有相同 `msgId/eventId`、`source=MQ`、递增的 `reconsumeTimes` 和先后时间，且 outbox 发送尝试仍为 1，最后 MySQL/ES v1 相同。重试队列的 queueId/queueOffset 可以变化，不能用队列位置必须相同作为消息身份判断。

## 官方依据

- [RocketMQ Spring 2.3.4：syncSend 源码](https://github.com/apache/rocketmq-spring/blob/rocketmq-spring-all-2.3.4/rocketmq-spring-boot/src/main/java/org/apache/rocketmq/spring/core/RocketMQTemplate.java)
- [RocketMQ Spring 2.3.4：消费者注解](https://github.com/apache/rocketmq-spring/blob/rocketmq-spring-all-2.3.4/rocketmq-spring-boot/src/main/java/org/apache/rocketmq/spring/annotation/RocketMQMessageListener.java)
- [Elasticsearch 8.17 Index API：外部版本与 refresh](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/docs-index_.html)

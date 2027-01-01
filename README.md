# ShoreMQ

给 Python 后端使用的单机 C++17 消息服务。适合在同一台机器上分发事件、安排延时任务和恢复失败工作。当前为可运行原型，未接入知岸生产服务。

## 快速运行

macOS 或 Linux，CMake 3.16+、SQLite3 开发库、Python 3.9+。公告示例需要 Python 的 SQLite 支持 FTS5 trigram。Python 客户端无需安装第三方包。

```sh
cmake -S . -B build && cmake --build build
python3 -m unittest -v
ROOT="$PWD"
RUN=$(mktemp -d)
echo "$RUN"
(cd "$RUN" && exec "$ROOT/build/shoremq") &
PID=$!
sleep 1
(cd "$RUN" && python3 "$ROOT/scenarios.py")
# 可选，传入你自己的公开公告 JSON 目录
# (cd "$RUN" && python3 "$ROOT/shorely.py" /absolute/path/to/feeds)
kill "$PID"
```

保留 RUN 目录，再次在同一目录启动即可恢复。scenarios.py 使用固定演示 ID，每次演示请用新目录。仅限同一用户的可信进程，目录权限建议 0700。

## 知岸接入 · PostgreSQL

知岸业务库使用 PostgreSQL。安装 `python3 -m pip install -r requirements-postgres.txt`，通过环境变量 SHOREMQ_DSN 指向独立开发库，在上面的 kill 之前执行以下命令。

```sh
(cd "$RUN" && python3 "$ROOT/postgres.py" /absolute/path/to/feeds)
```

该入口会创建 shoremq schema 和三张表。outbox 保存待发送事件，progress 维护每个来源的版本和行数，notices 保存可检索公告。示例查询为 `SELECT title FROM shoremq.notices WHERE title ILIKE '%公务员%'`。SQLite 的 view.db 仅供离线演示。两种演示应使用各自独立的 RUN，避免共享消费进度。

在 Python 业务代码里将下列调用与业务写入放在同一 psycopg 连接的同一事务中。若使用 SQLAlchemy，需通过当前 Session 的事务写 outbox，另开连接会破坏原子性。本仓库未修改业务 ORM。

```python
from postgres import Outbox
with db.transaction():
    # 此处用 db 写入业务表
    Outbox(db).publish("essay.submitted.v1", "submission-7-v1", {"submission_ref": "demo-7"})
```

转发进程用 autocommit=True 的独立连接执行 relay。SKIP LOCKED 允许并行领取，发送期间持有行锁，异常则回滚。生产部署应为失败事件增加退避和隔离，当前批处理遇错误会停止。消息提交后返回丢失可重发同一键。消费端先按来源版本更新 PostgreSQL，再 ACK。文件导入只同步最新快照，文件本身不在数据库事务中。SHOREMQ_TEST_DSN 仅可用于空白测试库。

## 四条业务路径

| 场景 | Python 负责 | Broker 负责 | 验证程度 |
|---|---|---|---|
| 公告更新 | 读取公开快照，更新全文索引与计数 | 两个组独立确认，可后订阅 | 本地 65 份快照、852 行重复导入两次，行数一致 |
| 次日复测 | 按学习时区计算时间，执行前检查订正状态 | 到期后允许领取 | 示例用 300 毫秒模拟 |
| 申论提交 | 保存正文，只传引用，批改结果按提交版本幂等写入 | 批改组续租、退避、死信回放，分析组独立执行 | 模拟失败与恢复，无真实模型调用 |
| 岗位雷达 | 计划按地区和批次生成变更，重新匹配订阅条件 | 规划拆分索引、推荐、提醒组 | 尚未实现业务适配 |

公告输入文件名匹配小写英文前缀加下划线的 JSON，顶层为含 items 数组的对象。只读取 title、url、region 用于展示。采集进程原子替换文件后独立运行 shorely.py。版本依赖递增的文件修改时间，快照扫描可能漏掉两轮扫描间的中间版本，删除来源需显式空快照。计数是各来源行数之和，跨来源允许重复。用 SQLite 查询 view.db 中的 notices 表，例 `SELECT title FROM notices WHERE notices MATCH '公务员'`。

## 客户端

```python
from shoremq import Client

mq = Client("broker.sock")
mq.subscribe("jobs.changed", "index")
mq.publish("jobs.changed", "batch-1-v2", {"batch": 1, "version": 2})
task = mq.get("jobs.changed", "index", lease_ms=30000)
if task:
    print(task.data)  # 真实业务先提交索引事务
    mq.finish(task)
```

## 实现与取舍

- 四个线程处理 Unix socket 连接。每连接一条换行结尾命令，空格分隔，最多 4 MiB，消息体为 Base64 JSON。客户端超时后发送方用同一 topic、key、绝对到期毫秒数和内容重试。相同键不同内容报 conflict。
- C++ 实现订阅补发、调度、租约、确认与回放。SQLite WAL 和 FULL 同步负责持久化。互斥锁串行化单连接事务，事务提交后才应答。发布时为每个已订阅组写一条投递记录，新增组补齐历史。代价是写放大和历史回填阻塞。
- GET 按 ready 和 id 选取到期任务，写入随机租约令牌并增加次数。ready 在领取后表示租约截止时间。ACK、EXTEND、FAIL 要求令牌匹配且租约有效。EXTEND 从当前时间重新计时。系统时钟跳变会影响调度。
- FAIL 由调用者指定延迟。第三次失败进入死信，第三次超时在下一次 GET、STATS 或 DEAD 时归档。DEAD 最多列出前 100 个 ID，REPLAY 重置尝试次数。pending 包含延时和执行中任务。不同任务可并发完成，无严格顺序承诺。
- 消费者写库后 ACK 前崩溃会重复投递。公告示例用来源版本与索引更新同事务防止旧快照覆盖新结果。真实通知需另设发送幂等键。PostgreSQL 示例通过 outbox 处理业务提交与发布之间的故障窗口。
- 普通主题默认保留历史，练习主题有定期清理。未提供远程鉴权、复制及高可用。禁止放入个人简历、答卷正文、密钥等敏感数据。

## 后续验收计划

1. 岗位批次与 outbox。模拟业务提交后立即杀死转发器，重启后检查所有批次均已送达，同一版本只生效一次。
2. 调度与运维。加入取消复测、优先级、公平限流、积压年龄和死信告警，验证批改积压时复测仍准时可领。
3. 存储和性能。固定消息大小、订阅组数与同步策略，记录吞吐、P95/P99、磁盘增量和恢复时间。对比当前 SQLite 基线与分段追加日志、批量刷盘、稀疏索引版本。加入保留期和离线组保护。
4. 只有跨主机需求明确后再加入网络传输、身份认证和分区所有权。发布性能数据前保留可复现脚本与机器配置。

## 刷题画像与小服务器部署

[接入契约、部署模板、容量估算和基准复现](deploy/README.md) · [批处理服务](practice.py) · [合成负载](bench_practice.py)

新增练习流水的 PostgreSQL 批次转发和按日画像更新。TRIM topic age_ms 提供显式历史清理，默认只有练习 worker 定期调用。处理过的批次不会因重复投递而再次增加训练计数。仓库不包含产品用户数据、业务前端或私有数据库配置。

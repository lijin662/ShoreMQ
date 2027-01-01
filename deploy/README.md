# 单机部署与容量验证

目标试验机为 Linux 2 vCPU、2 GiB、SSD。模板尚未在该规格实机验收。Broker 使用本机 Unix socket，API 只写 PostgreSQL，只有消费进程需访问 socket。无需额外 Redis、独立消息集群或公网消息端口。

## 接入契约

1. 构建目录为 /opt/shoremq/build，建立无登录权限的 shoremq 系统用户。代码由管理员所有，仅运行目录对服务账号可写。在 /opt/shoremq/.venv 安装 requirements-postgres.txt。
2. 先在测试库验证。业务库需存在 guest_profiles(id uuid PRIMARY KEY, personalized boolean NOT NULL)。管理员用迁移账号运行 python practice.py init，创建独立 practice schema。生产环境应由迁移系统管理。对 API 和 worker 分别授予所需表、序列和 schema 权限。worker 需要读取和锁定画像行。
3. API 在原有 PostgreSQL 事务中写入 practice.events。每次作答使用新 UUID，重试沿用同一 ID。冲突时核对原内容，内容不同应拒绝。调用前按会话锁定用户并核实授权。关闭授权须在同一事务清除该用户的 events 和 daily，删除用户由外键级联处理。
4. 在 /etc/shoremq/practice.env 写入 SHOREMQ_DSN，文件由 root 管理，权限 0600，禁止提交。复制两个 service 到 /etc/systemd/system，运行 systemctl daemon-reload 和 systemctl enable --now shoremq.service shoremq-practice.service。检查服务日志、积压和重启次数，再小流量开放。
5. 回滚先关 API 新增投影开关，保留业务首答。等未处理行清零再停 worker 和 broker，保留数据库、WAL 与回滚期间的记录。不要直接清空队列。

## 成本控制与故障边界

- 单 worker 最多 256 条一批。小批量暂停 50ms 合并到达的记录，空闲等待 250ms，队列不可用时等待 2 秒再连接。消息只携带批次 UUID。已预约未完成的批次 60 秒后可重发。应用结果和删除批次在同一事务中，ACK 丢失不会重新计数。
- 每分钟对 practice.batch.v1 执行一次 TRIM，最多回收 512 条所有消费组已确认超过 24 小时的历史，保留全局最大 ID。历史删除同时结束该消息的重放与键去重窗口。SQLite 内部复用空页，文件大小未必下降。死信和长期积压需人工排查。业务侧须自行约定 PostgreSQL 明细保存期与幂等期限，当前不自动删除业务流水。
- 先以单 API 进程、5 个活动数据库请求、1 个 worker 和 64–128 MiB PostgreSQL shared_buffers 试验。systemd 限额为起点，未约束 PostgreSQL、API 和系统缓存。启用反向代理限流和请求体限制。静态题目按版本缓存，用户数据禁止共享缓存。不要在这台机器上运行大模型。
- 检查 SQL 见下。持续增长或最老等待超过两分钟时检查死信、授权锁、数据库空间与 worker。若存在永久错误，60 秒重发可能不断积累失败消息。对异常批次先隔离并调查，切勿通过删除未处理流水来清空积压。

```sql
SELECT count(*), now()-min(submitted) AS oldest FROM practice.events WHERE NOT applied;
SELECT count(*) FROM practice.batches WHERE retry_at <= now();
SELECT pg_size_pretty(pg_total_relation_size('practice.events'));
```

## 重现后台基准

构建后，设置 SHOREMQ_TEST_DSN 指向空白、可丢弃的 PostgreSQL 16 数据库。运行 python bench_practice.py。它会创建表、生成十万名虚拟用户和十万条作答，计时从预约首批开始，到最后一批 ACK 完毕。仅用于新测试库，运行后测试表仍在。另用独立空库执行 python -m unittest -v。

本地 Apple Silicon、PostgreSQL 16.2、单 worker 的一次测量为 391 批、4.664 秒，约 21440 条记录/秒。这里未包含 HTTP、认证、用户录入和跨网络延迟。按 10 万日活、每人 20 次提交估算，每日 200 万次，全天均值约 23 次/秒。若其中 20% 集中到 10 分钟则约 667 次/秒。十万人在 10 秒内各提交一次则需要 10000 次/秒。容量承诺必须以目标机器的持续压测为准。

# 聊天室网站（Redis + MySQL 双库架构）

HCIP 数据科学与大数据技术本科 1 班《酒店卡口基于NoSQL数据库检索技术项目实践》整周实训
**项目一：用 Redis 开发一个聊天室网站**

- 姓名：蔡凌毅
- 学号：2024103051109
- 班级：24 数据科学与大数据技术本科 1 班

## 一、项目简介

50 人以内的内部聊天室。用户输入昵称即可进入，页面显示最近消息与在线人数；同一昵称短时间内不能重复发送相同内容；内存中的数据量必须可控，更早的消息可翻查；服务或缓存重启后历史消息不能丢。

实时与持久两种需求压在同一条功能路径上：**Redis 承担"快"（实时状态），MySQL 承担"真"（持久事实）**。

## 二、采用的架构类型

分层单体架构（Layered Monolith）+ 旁路缓存（Cache-Aside）+ 热冷分层存储（Hot-Cold Tiering）

```text
浏览器 ──HTTP/Cookie──▶ 视图层(Flask, src/app.py)
                            │ 所有读写经服务层，视图层不接触存储
            ┌───────────────┴────────────────┐
            ▼                                ▼
     实时服务层(realtime.py)           持久服务层(persistent.py)
     昵称占位/令牌/热窗口/限流/在线      账号落库/归档写库/审计/历史分页
            │                                ▲
            ▼                                │ 批量·幂等 INSERT IGNORE
     Redis 热区(七类 chat:* key) ──归档队列──▶ 归档Worker(archiver.py)
                                      ┌──────┴──────┐
                                      MySQL 冷区(三张表)
```

详细架构说明、六条数据流向、key 清单与一致性策略见 [docs/architecture.md](docs/architecture.md)。

## 三、数据架构说明

- **MySQL 8.0（权威持久层 / 冷区）**：`accounts`（昵称唯一约束）、`messages`（幂等键唯一约束 + 时间索引 + 昵称序号复合索引）、`audit_logs`（昵称时间复合索引）。唯一性的最终裁决在 MySQL。
- **Redis 5.0（实时缓存与状态层 / 热区）**：统一前缀 `chat:`，七类 key——昵称占用集合（Set）、会话令牌（String，TTL 30 分钟）、热消息窗口（List，LTRIM 控长 200）、归档待写/备份队列（List）、在线集合（Set）、活跃时间映射（Hash）、刷屏限制标记（String，TTL 120 秒）。
- **读路径 = Cache-Aside**：先读 Redis，为空才回源 MySQL，回填只写最近 200 条。
- **写路径 = Write-Behind**：请求只写 Redis 即返回成功，归档 Worker 批量、幂等落库（INSERT IGNORE + msg_key 唯一索引）。
- **关联方式**：两库用昵称做逻辑关联，不建外键、不做跨库 JOIN。

## 四、运行步骤

```bash
# 1. 准备环境：Python 3.8+、MySQL 8.0、Redis 5.0+
# 2. 建库建表（MySQL）
mysql -uroot -p < sql/init.sql

# 3. 配置连接信息
copy .env.example .env    # 填入 MYSQL_PASSWORD 等

# 4. 创建虚拟环境并安装依赖
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt

# 5. 启动 Redis（若未作为服务运行）
.tools\redis\redis-server.exe --port 6379 --dir .tools\redis

# 6. 启动聊天室（内置归档 Worker 与在线清理线程）
.venv\Scripts\python -m src.app
# 浏览器访问 http://127.0.0.1:5000

# 7. 验收测试（F1-F7 / N1-N4）
.venv\Scripts\python -m tests.run_tests

# 8. Redis 故障重建（N4）
.venv\Scripts\python -m src.rebuild
```

## 五、Trae 使用说明

- **环境搭建**：在 Trae 中打开项目根目录，全部命令（venv 创建、pip 安装、Redis 启动、服务运行、测试执行）均通过 Trae 内置终端完成。
- **编码**：所有源文件在 Trae 编辑器内编写；借助 AI 对话完成 Redis 原子命令选型（SADD / SET NX EX / RPOPLPUSH）与分层边界设计，生成代码均能由本人解释。
- **运行与调试**：报错交给 AI 分析并截图留痕；源代码管理面板完成暂存、提交与推送，提交信息带 feat: / fix: / docs: / refactor: 前缀。

## 六、验收对照表

| 编号 | 需求 | 验收判据 | 实现位置 | 测试结果 |
|---|---|---|---|---|
| F1 | 昵称登录 1-32 位，重复拒绝 | 并发 10 次登录同一昵称仅 1 次成功，账号表仅 1 行 | realtime.occupy_nickname（SADD 原子占位）+ accounts.uk_nickname | tests F1 ✓ |
| F2 | 30 分钟无操作重新登录 | 删除令牌后访问聊天室页跳回登录页 | SET EX 1800 + validate_token 滑动续期 | tests F2 ✓ |
| F3 | 显示最近 20 条 | 造 30 条数据后检查首屏 | LRANGE chat:hotmsg 0 19 | tests F3 ✓ |
| F4 | ≤500 字；120 秒重复内容拒绝 | 第二次被拒且提示秒数正确 | SET chat:limit:{昵称}:{摘要} NX EX 120 + TTL | tests F4 ✓ |
| F5 | 在线人数/列表，10 分钟超时离线 | 双窗口验证进出与超时清理 | chat:online + chat:active + 定时清理线程 | tests F5 ✓ |
| F6 | 历史翻页每页 20 条 | 连续翻 3 页不重不漏，最早页有提示 | MySQL 主键游标分页 WHERE id < before | tests F6 ✓ |
| F7 | 热窗口 ≤200，更早消息查 MySQL | 发 300 条后窗口 ≤200 且历史可查 | LPUSH+LTRIM + fetch_history_page | tests F7 ✓ |
| N1 | 并发正确性 | 10 线程 × 10 轮脚本 | tests/test_concurrent_login | tests N1 ✓ |
| N2 | 发送 P95 ≤ 100ms 且不随历史增长 | 累计 1000 条后复测 | Write-Behind 只写内存 | tests N2 ✓ |
| N3 | 落地时延 ≤ 3 秒 | 对账查询记录时延 | 归档 Worker 0.5s 周期 | tests N3 ✓ |
| N4 | 清空 Redis 可重建，差异为 0 | 重建脚本 + 对账输出 | src/rebuild.py | tests N4 ✓ |

## 七、目录结构

```text
├── README.md              # 本文件
├── .gitignore             # 忽略 venv/pycache/.env/.log/.rdb 等
├── .env.example           # 配置占位（真实 .env 不入库）
├── requirements.txt       # Flask 2.x / pymysql / redis-py / DBUtils
├── sql/init.sql           # 建库建表脚本，可直接执行
├── docs/architecture.md   # 架构图、六条数据流向、表与 key 清单、一致性策略
├── src/                   # 源代码（分层单体）
│   ├── app.py             # 视图层（Flask 路由）
│   ├── config.py          # .env 配置加载
│   ├── rebuild.py         # Redis 重建脚本（N4）
│   ├── db/                # MySQL / Redis 连接池
│   ├── services/          # 实时服务层 / 持久服务层 / 归档机制 / key 登记
│   └── templates/         # Jinja2 模板（登录页 / 聊天页）
└── tests/run_tests.py     # F1-F7 / N1-N4 验收测试
```

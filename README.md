# 园区监控取证下载台（Flask + Docker Compose）

值班员把只读冷盘里的监控录像复制到容量有限的热盘，再通过网页限时、可限速地下载取证。
系统围绕“**整份预留空间、排队、写全才开放、到期不断流、失败删残片**”这几条规则实现。

## 1. 目录结构

```
.
├── app/
│   ├── __init__.py        # Flask 工厂、路由、限速流式下载
│   ├── manager.py         # JobManager：配额/预留/复制/收割，全部线程安全
│   └── templates/
│       └── index.html     # 单页界面（配额、下单、工单表，2 秒轮询）
├── scripts/
│   ├── seed_cold.py       # 预置大小不同的冷盘归档（默认 4/8/16/32 MiB）
│   └── entrypoint.sh      # 冷盘卷首次初始化（镜像 → 只读卷）
├── tests/selfcheck.py     # 交付自测：5 个场景 25 项断言
├── wsgi.py                # gunicorn / flask 入口
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 2. 状态机与规则实现

工单状态：`QUEUED → COPYING → OPEN → EXPIRING → DONE`，旁路 `REJECTED` / `FAILED`。

| 需求 | 实现位置与做法 |
| --- | --- |
| 值班员设定热盘配额 | `POST /quota`，`JobManager.quota`，单位字节；配额缩小到已预留以下时红色告警且不再启动新复制 |
| 整份预留空间 | 复制开始前一次性 `reserved += 整份大小`（`manager._scheduler_loop`），不是边写边占 |
| 单份超额直接退回 | 受理时 `size > quota` 即置 `REJECTED`，不进队列、不占预留，页面显示退回原因（HTTP 409） |
| 暂时放不下排队 | 严格 **FIFO**：只看队首，队首都放不下就等待，不会插队抢后面的单 |
| 写全才开放并计时 | 先写 `*.part`，`flush + fsync` 后 `os.replace` 原子改名，才置 `OPEN` 并记录 `opened_at / expires_at` |
| 到期停接新下载 | 收割线程把到期单置 `EXPIRING`；`acquire_download` 只认 `OPEN`，到期后请求返回 404 |
| 在途结束才删副本 | `EXPIRING` 且 `active_downloads == 0` 才删除文件、`reserved -= size`、置 `DONE`；流式生成器 `finally` 保证客户端断开也会释放计数 |
| 冷盘失败删残片、队列继续 | 复制中 `OSError`（含故障注入）→ 删除 `.part` 与目标文件、释放预留、置 `FAILED`，调度线程立刻处理下一单 |
| 限速下载 | `GET /jobs/<id>/download?rate=<字节/秒>`，256 KiB/块 `sleep(len/rate)`；`rate=0` 不限 |
| 模拟读盘中断 | 下单勾选“模拟读盘中断”，复制过半（`copied*2 >= size`）注入一次 `OSError` |
| 查看占用与等待时长 | 页面与 `/api/status` 同时展示逻辑预留、热盘实占（扫描目录，能看出残片）、每单 `wait_seconds`（受理→开放） |

并发模型：**单进程 + 两个守护线程**（复制调度、到期收割）+ gunicorn `gthread` 16 线程处理请求；
所有共享状态在一把 `RLock` + `Condition` 下访问。因此 compose/Dockerfile 固定 `-w 1`，
多 worker 会让内存中的工单状态分裂。

## 3. 启动方式

### Docker Compose（推荐）

```bash
docker compose up -d --build      # 首启自动把镜像内冷盘归档初始化到只读卷
# 浏览器打开 http://<宿主>:8000
docker compose logs -f forensic
docker compose run --rm selfcheck # 运行交付自测（独立热盘卷）
docker compose down               # 加 -v 连卷一起清掉
```

冷盘卷 `cold_archive` 以 `:ro` 挂载，应用对冷盘只读；热盘卷 `hot_disk` 可写。
应用每次启动会清空热盘遗留副本（配额状态只在内存，重启即新班次）。

### 本地直接运行（无 Docker 时）

```bash
pip install -r requirements.txt
python3 scripts/seed_cold.py ./data/cold_archive          # 预置冷盘
COLD_DIR=./data/cold_archive HOT_DIR=./data/hot_disk \
  python3 wsgi.py                                          # 默认 :8000
python3 tests/selfcheck.py                                 # 自测（临时目录，自动清理）
```

## 4. 自测与实测记录

`tests/selfcheck.py` 用 Flask test client + 真实后台线程，6 个场景共 **27 项断言，全部通过**
（Python 3.11.2 / Flask 3.1.3，本机无 Docker，容器内可用 `docker compose run --rm selfcheck` 复跑）：

1. **单份超额退回**：2 MiB 录像对 0.5 MiB 配额 → `REJECTED`、预留 0、热盘无文件；配额调大后同文件可正常开放。
2. **配额争用（FIFO）**：配额 5 MiB、连下三个 2 MiB 单 → 前两个 `OPEN` 占满 4 MiB 预留，第三单 `QUEUED`；
   首单收割后第三单立即续放，预留回到 4 MiB，等待时长被记录；热盘实占始终等于逻辑预留（无残片）。
3. **到期不断流（单连接）**：2 秒开放窗口 + 256 KiB/s 限速（完整下载约 8 秒）→ 到期后状态变 `EXPIRING`、
   新下载请求 404，但在途传输完整收到 2 MiB 且与冷盘原件 `cmp` 一致；传输结束后才删副本、预留归零。
4. **到期不断流（多连接）**：两路并发下载同时跨过到期点，`active_downloads=2` 期间副本保留，
   两路都完整收到 1 MiB 后才收割为 `DONE`。
5. **冷盘读盘失败**：故障单复制过半报错 → `FAILED`、`.part` 残片删除、自身预留释放，
   后续排队单照常 `OPEN` 且副本完整。
6. **限速与断开**：1 MiB 文件按 256 KiB/s 完整下载实测 **4.00 s**；客户端只读一块就断开，
   `active_downloads` 靠生成器 `finally` 回落为 0，窗口未到期则副本保留。

另外用真实 HTTP 服务做过端到端冒烟：页面 200、`/api/status` 正常、超额提交返回 409 并显示原因、
故障单 `FAILED`、限速下载文件与原件一致、`EXPIRING` 单再请求返回 404、收割后状态 `DONE` 且文件删除。

## 5. 待补事项 / 已知限制

- **状态只在内存**：进程重启后工单记录丢失（热盘副本启动时清空）。生产化应引入 SQLite/外部存储，
  并在启动时按持久化状态恢复预留与计时。
- **单进程约束**：依赖 `RLock` 与后台线程，不能水平扩多 worker；要扩容需把调度/收割拆成独立服务或加分布式锁。
- **配额是逻辑字节数**：不感知热盘真实文件系统容量与预留块开销，部署时应把配额设为略小于物理容量。
- **故障注入是确定性开关**：复制过半必报错，用于演练；真实冷盘错误路径（`OSError`）与它共用同一清理逻辑，
  但未覆盖权限错误、磁盘满等更细的故障分类。
- **无鉴权/审计**：当前面向可信值班网络；上线需加登录、操作审计与 CSRF 防护。
- **时间以容器时钟为准**：开放窗口依赖系统时间，跨容器部署需做时钟同步（NTP）。
- 下载限速为应用层节流，单连接限速；多连接并发时总吞吐按连接数叠加。

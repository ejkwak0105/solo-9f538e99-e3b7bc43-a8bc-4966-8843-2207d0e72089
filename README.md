# 园区监控取证下载台（Flask + Docker Compose）

值班员把只读冷盘里的监控录像复制到容量有限的热盘，再通过网页限时、可限速地下载取证。
系统围绕“**整份预留空间、排队、写全才开放、到期不断流、失败删残片**”这几条规则实现；
接收方下载后凭**签收编号**核对本地录像与发出的副本是否一致（只提交字节数与 SHA-256）。

## 1. 目录结构

```
.
├── app/
│   ├── __init__.py        # Flask 工厂、路由、签收编号、限速流式下载
│   ├── manager.py         # JobManager：配额/预留/复制/收割/签收，全部线程安全
│   └── templates/
│       └── index.html     # 单页界面（配额、下单、工单表、签收面板，2 秒轮询）
├── scripts/
│   ├── seed_cold.py       # 预置大小不同的冷盘归档（默认 4/8/16/32 MiB）
│   └── entrypoint.sh      # 冷盘卷首次初始化（镜像 → 只读卷）
├── tests/selfcheck.py     # 交付自测：12 个场景 67 项断言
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
| 写全才开放并计时 | 先写 `*.part`，`flush + fsync` 后 `os.replace` 原子改名，才置 `OPEN` 并记录 `opened_at / expires_at`，同时保存正文 SHA-256 |
| 到期停接新下载 | 收割线程把到期单置 `EXPIRING`；取号/下载只认 `OPEN`，到期后请求返回 404 |
| 在途结束才删副本 | `EXPIRING` 且 `active_downloads == 0` 才删除文件、`reserved -= size`、置 `DONE`；流式生成器 `finally` 保证客户端断开也会释放计数 |
| 冷盘失败删残片、队列继续 | 复制中 `OSError`（含故障注入）→ 删除 `.part` 与目标文件、释放预留、置 `FAILED`，调度线程立刻处理下一单 |
| 限速下载 | `GET /jobs/<id>/download?rate=<字节/秒>&receipt=<编号>`，256 KiB/块 `sleep(len/rate)`；`rate=0` 不限 |
| 模拟读盘中断 | 下单勾选“模拟读盘中断”，复制过半（`copied*2 >= size`）注入一次 `OSError` |
| 查看占用与等待时长 | 页面与 `/api/status` 同时展示逻辑预留、热盘实占（扫描目录，能看出残片）、每单 `wait_seconds`（受理→开放） |

### 2.1 签收编号与 SHA-256 核对

每次下载对应一个独立签收编号（receipt），同一工单的**并发下载与重试各取新编号**，编号一次性使用。

签收记录状态机：`SENDING → PENDING → SIGNED`，旁路 `INTERRUPTED` / `MISMATCH`。

| 状态 | 含义 | 页面展示 |
| --- | --- | --- |
| `SENDING` | 已取号，正文还在传（或还没开始拉） | 传输中，提交核对会被拒（409） |
| `PENDING` | 服务端已把该次下载正文**完整发完**（已发字节=正本字节），等接收方核对 | 待签收 |
| `INTERRUPTED` | 传输中断（客户端断开/未发完整份/下载前窗口到期），**不可签收**，只能重新取号下载 | 传输中断，附已发/正本字节 |
| `MISMATCH` | 提交过核对但字节数或 SHA-256 不符；可重新选本地文件再核对 | 文件不符，附不符原因 |
| `SIGNED` | 正文已完整发出 **且** 字节数与摘要都相符，记为已签收（幂等，重复提交返回提示） | 已签收 |

接口与流程：

1. `POST /jobs/<id>/receipts`：发起一次下载即返回 16 位签收编号（仅 `OPEN` 工单可取，否则 404）。
2. `GET /jobs/<id>/download?receipt=<编号>`：凭号下载，响应头 `X-Receipt-Id` 回传编号；
   流式生成器在 `finally` 里按**实际交出的字节数**结算——等于正本大小置 `PENDING`，否则 `INTERRUPTED`。
   不带 `receipt` 的直连旧链接会现场自动补一个编号（兼容）。
3. 接收方在页面凭编号选择本地文件，浏览器用 **Web Crypto（`crypto.subtle.digest`）本地算 SHA-256**，
   **只提交字节数与摘要，不上传文件**：`POST /receipts/<编号>/ack`。
4. 服务端用工单记录的正本节长与 SHA-256 核对：字节数不符或摘要不符 → 409 + `MISMATCH` 并写明原因；
   两者都相符 → `SIGNED`。参数非法（负数、非 64 位十六进制）→ 400。
5. 热盘副本按原规则回收（`EXPIRING → DONE`、删文件、释放配额）**不影响签收**：正本的字节数与
   SHA-256 保存在内存中的工单/签收记录里，本班次任何 `PENDING/MISMATCH` 编号回收后仍可核对签收。

并发模型：**单进程 + 两个守护线程**（复制调度、到期收割）+ gunicorn `gthread` 16 线程处理请求；
所有共享状态（含 `receipts`）在一把 `RLock` + `Condition` 下访问。因此 compose/Dockerfile 固定 `-w 1`，
多 worker 会让内存中的工单/签收状态分裂。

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

`tests/selfcheck.py` 用 Flask test client + 真实后台线程，**12 个场景共 67 项断言，全部通过**
（Python 3.11.2 / Flask 3.1.3 / Werkzeug 3.1.9，本机无 Docker，容器内可用
`docker compose run --rm selfcheck` 复跑）：

1. **单份超额退回**：2 MiB 录像对 0.5 MiB 配额 → `REJECTED`、预留 0、热盘无文件；配额调大后同文件可正常开放。
2. **配额争用（FIFO）**：配额 5 MiB、连下三个 2 MiB 单 → 前两个 `OPEN` 占满 4 MiB 预留，第三单 `QUEUED`；
   首单收割后第三单立即续放，预留回到 4 MiB，等待时长被记录；热盘实占始终等于逻辑预留（无残片）。
3. **到期不断流（单连接）**：2 秒开放窗口 + 256 KiB/s 限速（完整下载约 8 秒）→ 到期后状态变 `EXPIRING`、
   新取号请求 404，但在途传输完整收到 2 MiB 且与冷盘原件 `cmp` 一致；传输结束后才删副本、预留归零。
4. **到期不断流（多连接）**：两路并发下载（各自独立签收编号）同时跨过到期点，`active_downloads=2`
   期间副本保留，两路都完整收到 1 MiB 后才收割为 `DONE`。
5. **冷盘读盘失败**：故障单复制过半报错 → `FAILED`、`.part` 残片删除、自身预留释放，
   后续排队单照常 `OPEN` 且副本完整。
6. **限速与断开**：1 MiB 文件按 256 KiB/s 完整下载实测 **4.00 s**；客户端只读一块就断开，
   `active_downloads` 靠生成器 `finally` 回落为 0，窗口未到期则副本保留，该编号落 `INTERRUPTED`。
7. **签收核对主链路**：取号即 `SENDING`（传输中提交核对被拒）；完整下载后 `PENDING`；
   字节数不符、摘要不符分别得到带原因的 `MISMATCH`（409）；正确字节数+SHA-256 → `SIGNED`；
   重复签收幂等；坏参数（负数/非十六进制）400；服务端正本摘要与冷盘原件逐字节一致。
8. **并发下载独立编号**：同一工单三路并发拿到三个互不相同的 16 位编号，分别完整下载；
   编号不可复用（重试必须重新取号，复用返回 404）；两路正常签收、一路先 `MISMATCH` 再补签成功。
9. **传输中断不可签收**：限速下只读一块即断开 → 编号 `INTERRUPTED` 且记录已发字节；
   即使提交“恰好正确”的字节数和摘要也拒签；重新取号重试可正常 `SIGNED`。
10. **回收后签收**：2 秒窗口到期、热盘副本删除且配额归零（`DONE`）后，本班次 `PENDING` 编号
    凭内存中的正本节长/摘要仍可成功 `SIGNED`；`DONE` 工单不再发新编号。
11. **直连兼容**：不带 `receipt` 参数的旧下载链接自动补发编号，响应头 `X-Receipt-Id` 可查，
    正文完整且该编号同样可签收。
12. **取号后到期**：取号后不拉正文，等工单到期收割（`DONE`）再凭旧号下载 → 404，
    编号落 `INTERRUPTED`（已发 0 字节）、不可签收，且在途计数不泄漏。

另外对真实 gunicorn（`gthread` 16 线程）做了 HTTP 端到端冒烟（25 项检查全过），含：

- 页面 200 且渲染签收面板与五种状态徽标；取号 → 带号下载 → 响应头回传编号；
- 真实 TCP socket 读一半即断开 → 编号 `INTERRUPTED`、已发字节少于正本、拒签；
- 截断文件签收 → 409 `MISMATCH`（页面给出“字节数不符”）；正确文件补签 → `SIGNED`；
- 并发编号互不相同、未知编号 404、坏参数 400、到期回收后签收记录仍在且可签收。

## 5. 待补事项 / 已知限制

- **状态只在内存**：进程重启后工单与签收记录丢失（热盘副本启动时清空，重启即新班次）。
  生产化应引入 SQLite/外部存储，持久化工单、签收编号与正本摘要，并在启动时恢复预留与计时。
- **单进程约束**：依赖 `RLock` 与后台线程，不能水平扩多 worker；要扩容需把调度/收割拆成独立服务或加分布式锁。
- **配额是逻辑字节数**：不感知热盘真实文件系统容量与预留块开销，部署时应把配额设为略小于物理容量。
- **故障注入是确定性开关**：复制过半必报错，用于演练；真实冷盘错误路径（`OSError`）与它共用同一清理逻辑，
  但未覆盖权限错误、磁盘满等更细的故障分类。
- **无鉴权/审计**：当前面向可信值班网络；上线需加登录、操作审计与 CSRF 防护，签收操作也应留审计痕。
- **时间以容器时钟为准**：开放窗口依赖系统时间，跨容器部署需做时钟同步（NTP）。
- 下载限速为应用层节流，单连接限速；多连接并发时总吞吐按连接数叠加。
- **浏览器端摘要能力**：页面用 Web Crypto 本地计算 SHA-256，要求安全上下文（HTTPS 或 localhost）；
  大文件走 `arrayBuffer()` 会占用与文件等大的内存，超大录像应改用 `FileReader` 分块流式哈希。
- **中断判定的边界**：服务端按“已交给 WSGI 层的字节数”结算；若最后一块在网络栈中丢失，
  编号可能显示 `PENDING`，但接收方文件必然不完整，签收时字节数/摘要核对仍会拦下，不会误签。

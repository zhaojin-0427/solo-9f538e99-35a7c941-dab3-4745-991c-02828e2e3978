# FAT16 双路 PCM 录音取回服务

录音机断电后，卡上两张 FAT16 分配表可能各坏一路。本服务以**只读**方式打开
分区镜像，从根目录 8.3 文件项出发，在两张 FAT 上交叉寻找与文件长度吻合的
完整簇链（两路允许跨表配对、但不得共用簇），两路 SHA-256 全部核准后才输出
16 位小端立体声 WAV。镜像头无效或找不到合格配对时返回 422 并说明原因。

在单次作业计数之上，本服务新增**按镜像文件名的累计实读额度账本**：可设定
该归档卷的累计实读上限（如样盘设 292 MiB）、查询已扣字节与余量；所有并发
取回共用同一上限，校验失败与下载断开前的实读也计入；额度不足立即停止读盘，
作业查询标明限额原因，已开始的流式下载中断使客户端可识别失败。账本持久化在
独立卷上，服务被强停（SIGKILL）并用原卷重启后累计扣减延续，强停记账偏差
≤ 2 MiB（默认落盘窗口 1 MiB）。

## 目录结构

```
app/                 FastAPI 服务（纯标准库 + fastapi/uvicorn/pydantic）
  reader.py          只读 pread 封装，统计镜像实读字节，读取前过额度账本
  quota.py           按镜像文件名的累计额度账本（强制扣减 + JSON 原子落盘）
  fat16.py           FAT16 引导扇区校验、根目录枚举、簇链遍历
  audio.py           流式 SHA-256、立体声交织、WAV 头
  main.py            路由、配对逻辑、两档取回、作业计数器、额度 API
  config.py          环境变量配置
scripts/make_sample.py  造样脚本（纯标准库）
scripts/demo_retrieve.py 命令行取回演示
tests/selftest.py        端到端自测（取回/拒收/预算/计数器/内存，53 项）
tests/quota_acceptance.py 额度验收（并发两档+摘要核验、耗尽、强停/重启）
data/                分区镜像目录，compose 以 :ro 只读挂载
spill/               低读量档临时区（本地运行用；compose 用命名卷）
Dockerfile, docker-compose.yml, requirements.txt
```

## 快速开始（Docker Compose）

```bash
# 1. 造样盘（约 96.1 MiB 镜像，两路各 48 MiB PCM）
python3 -I scripts/make_sample.py --out data/recorder.img

# 2. 启动
docker compose up --build -d

# 3. 浏览器打开 Swagger UI 演示
#    http://localhost:8000/docs
#    在 POST /retrieve 上 Try it out，body 示例见 data/recorder.json
```

请求体（字段即任务要求：镜像文件名、左右 8.3 名、原始 SHA-256、采样率）：

```json
{
  "image": "recorder.img",
  "left_name": "LEFTCHNL.WAV",
  "right_name": "RGHTCHNL.WAV",
  "left_sha256": "<data/recorder.json 中 left.sha256>",
  "right_sha256": "<data/recorder.json 中 right.sha256>",
  "sample_rate": 48000,
  "mode": "low-io"
}
```

`mode`：
* `low-io`（低读量档）：镜像**单遍**顺序读，边核哈希边交织，先写 WAV 临时
  文件再回传，回传后立即删除。预算：镜像实读 ≤ 98 MiB、正文实写 ≤ 98 MiB。
* `zero-tmp`（零落盘档）：第一遍按链读核哈希，核准后第二遍读并**流式直发**，
  WAV 正文绝不写盘。预算：镜像实读 ≤ 194 MiB、正文写盘 = 0。

## 累计实读额度 API（按镜像文件名）

额度账本以 `POST /retrieve` 请求里的 `image` 文件名（经同一套路径规范化，
如 `recorder.img`）为键，进程内强制、磁盘持久化，**同一镜像的所有并发作业
共用一个上限**。未设上限的镜像行为与旧版完全一致。

### 设定上限

```bash
# 样盘设 292 MiB = 306184192 字节，并从空账开始（reset=true 清零历史已扣）
curl -X PUT http://localhost:8000/quota/recorder.img \
  -H 'Content-Type: application/json' \
  -d '{"limit_bytes": 306184192, "reset": true}'

# 也可用 MiB 字段（按 1024² 换算）
curl -X PUT http://localhost:8000/quota/recorder.img -d '{"limit_mib": 292}'
```

返回（同时是查询响应）：

```json
{
  "image": "recorder.img",
  "ok": true,
  "enabled": true,
  "limit_bytes": 306184192,
  "limit_mib": 292.0,
  "charged_bytes": 0,
  "charged_mib": 0.0,
  "remaining_bytes": 306184192,
  "remaining_mib": 292.0,
  "used_bytes": 0, "deducted_bytes": 0, "balance_bytes": 306184192,
  "commit_window_bytes": 1048576
}
```

### 查询已扣与余量

```bash
curl http://localhost:8000/quota/recorder.img     # charged_bytes / remaining_bytes
curl http://localhost:8000/quota                  # 全部镜像账户
```

### 清零 / 删除

```bash
curl -X POST   http://localhost:8000/quota/recorder.img/reset   # 已扣清零、上限保留（“从空账”）
curl -X DELETE http://localhost:8000/quota/recorder.img        # 删除账户，恢复不设限
```

路径别名：`/quotas/{image}`、`/api/quota/{image}`；查询别名
`/quota/{image}/usage`、`/status`；设定也接受 `POST /quota/{image}`、
`POST /quota/limit`（体含 `image`），字段名兼容 `limit`/`max_bytes`/
`cap_bytes`/`quota_bytes` 与 `limit_mb`/`cap_mib`。OpenAPI 见 `/docs`。

### 计量与停止语义

* **所有实读都计入**：引导扇区/FAT 首项/根目录/FAT 页/簇链遍历，以及
  哈希第一遍、交织第二遍、低读量单遍落盘前的读取；即使随后 SHA-256
  校验失败（422）或客户端中途断开（作业 `aborted`），已完成的实读照常扣账。
  每次 `CountingReader.pread` 在读盘前向账本申报，`charged + size > limit`
  即抛 `quota_exceeded`，**本次读取不会发出**，正常运行期间
  `charged_bytes ≤ limit_bytes` 严格成立。
* **额度不足时**：
  - 响应头尚未发出（校验/哈希/低读量构建阶段）→ `HTTP 429`，
    `detail.error = "quota_exceeded"`，含 `limit_bytes/charged_bytes/
    remaining_bytes/requested_bytes/job_id`；
  - 流式下载已经开始（zero-tmp 第二遍）→ 响应头为 200 且已发出部分 WAV，
    随后连接中断（客户端读到 `IncompleteRead`/连接重置或长度短于
    `44 + 2*pcm`），作业终态 `status="quota_exceeded"`、
    `quota_reason`/`detail` 为中文限额说明，`/counters/{job_id}` 的
    `quota` 段给出账本实时值——客户端可明确识别为失败并可查询限额原因。
* **持久化与强停偏差**：账本写入 compose 命名卷 `quota-state:/state`
  （本地运行为 `$QUOTA_STATE_DIR`，默认 `SPILL_DIR/quota-state`），
  按 1 MiB 窗口原子落盘（tmp + fsync + `os.replace`），优雅关停也会 flush。
  `SIGKILL` 强停最多丢失一个落盘窗口的未刷盘增量（实测 0.80 MiB），
  满足“强停多扣/偏差至多 2 MiB”；重启后从磁盘恢复累计扣减，与原只读卷
  继续共用同一上限。

### 292 MiB 验收数字（本仓库实测）

样盘单次作业镜像实读：low-io `100,860,420` 字节（96.188 MiB），
zero-tmp `201,523,716` 字节（192.188 MiB，含元数据与两遍数据）。
从空账把上限设为 292 MiB（`306,184,192`），用屏障同时并发两档：

| 项 | 结果 |
|---|---|
| 两档 HTTP 200、WAV 各 `100,663,340` 字节 | 通过 |
| 两份 WAV 拆出左右 PCM 的 SHA-256 | 均等于 `data/recorder.json` 原始摘要 |
| 并发后 `charged_bytes` | `302,384,136` = 288.376 MiB，恰等于两作业实读之和 |
| `remaining_bytes` | `3,800,056`（3.624 MiB），两作业均未触限 |
| 半份 WAV 时 SIGKILL → 同卷重启 → 重发 zero-tmp | 持久化已扣 145.000 MiB，强停偏差 0.797 MiB ≤ 2 MiB |
| 重发作业 | 先 200 流式约 50 MiB 后触限断流，终态 `quota_exceeded` |
| 重启后账本恒等 | `C_final == C_disk + 重发作业实读`；`C_final = 291.997 MiB ≤ 292` |
| 强停前后累计实读 | R1 145.356 + R2 146.997 = 292.353 MiB ≤ 292 + 2 MiB |

一键复现（本机需先按上文装好依赖并在 8000 起服务；`kill-local` 会自行
拉起/强停/重启 uvicorn 子进程，无需 Docker）：

```bash
python3 tests/quota_acceptance.py concurrent --base http://127.0.0.1:8000
python3 tests/quota_acceptance.py exhaust    --base http://127.0.0.1:8000
python3 tests/quota_acceptance.py kill-local --port 8011
```

## 计数器与内存

* `GET /counters/{job_id}`：随时查询，含下载阶段实时值
  `image_bytes_read_live`、写盘 `body_bytes_written`、网络发送
  `body_bytes_served`、预算合规标志 `budgets_ok`；若该镜像设有额度，
  另附 `quota` 段（`limit_bytes/charged_bytes/remaining_bytes` 等），
  额度停止时 `status="quota_exceeded"`、`quota_exceeded=true`、
  `quota_reason` 为限额说明。
* `GET /jobs`：最近 100 个作业。
* `GET /debug/memory`：进程峰值 RSS（`getrusage`）。

## 本地无 Docker 运行（本仓库自测方式）

```bash
python3 -m venv --without-pip .venv        # 本机无 ensurepip 时
python3 -I get-pip.py  # 引导 pip 后
.venv/bin/pip install -r requirements.txt
IMAGE_ROOT=$PWD/data SPILL_DIR=$PWD/spill \
  .venv/bin/python -I -m uvicorn app.main:app --port 8000
python3 -I tests/selftest.py
```

## 样盘设计（scripts/make_sample.py）

* FAT16，512 字节扇区、8 扇区/簇（4 KiB 簇），共 24576 个数据簇；
* `LEFTCHNL.WAV`、`RGHTCHNL.WAV` 各 48 MiB（各 12288 簇，簇区互不相邻重叠）；
* 左路完整簇链**只写 FAT1**，FAT2 对应项清零；右路完整簇链**只写 FAT2**，
  FAT1 对应项清零——模拟两张表各坏一路；
* 生成 `recorder.json` sidecar，含两路原始 PCM 的 SHA-256、采样率与几何信息。

## 合格配对规则（app/fat16.py, app/main.py）

1. 引导扇区签名、BPB 字段、FAT16 簇数区间（4085..65524）、双 FAT 保留项
   一致性逐一校验，任何不符即 422；
2. 每路在两张 FAT 上各自独立走链：起点越界、空闲项、坏簇标记、簇环、
   链长与文件大小不符（按 `ceil(大小/簇大小)`）都判该路该表不合格；
3. 在 2×2 组合里找第一组**完整且簇集合不相交**的配对；
4. 两路 PCM 等长且为偶数字节；两路 SHA-256 都与请求一致才输出 WAV。

## 拒收返回

| 场景 | 状态码 |
|---|---|
| 镜像头/BPB 非法、非 FAT16、文件不存在、无合格链配对、长度不一致 | 422 |
| SHA-256 不匹配（返回体含两路实际摘要） | 422 |
| 累计实读额度不足（响应头未发出阶段） | 429 `quota_exceeded`（流式下载开始后触限则中断连接，作业标记 `quota_exceeded`） |
| 镜像文件名越界/路径穿越 | 400 |
| 镜像不存在 | 404 |
| 额度参数缺失/非法 | 400 / 422 |
| 请求体字段非法（mode、哈希格式等） | 422（pydantic） |

## 实测结果（本机 uvicorn 单 worker，样盘 96.1 MiB）

`tests/selftest.py` 共 53 项断言全过，关键数字：

| 指标 | low-io | zero-tmp | 预算 |
|---|---|---|---|
| 镜像实读 | 96.188 MiB | 192.188 MiB | ≤98 / ≤194 MiB |
| WAV 正文写盘 | 96.0 MiB | 0 MiB | ≤98 / =0 MiB |
| 网络发送 | 96.0 MiB | 96.0 MiB | — |
| 峰值 RSS（含解释器，多作业后） | 约 72~74 MiB | 同左 | ≤96 MiB |

两档输出 WAV 字节级完全一致，拆出的左右声道 SHA-256 与 sidecar 原始 PCM
摘要一致；下载中途查询计数器可见读/发字节持续增长；客户端中途断连时，
作业在一个数据块延迟内转为 `aborted`、停止读盘且正文写盘仍为 0。

> 说明：容器内 `mem_limit: 128m` 是给 Python 运行时的硬上限；应用自身
> `getrusage` 实测峰值 RSS 约 65 MiB，满足 96 MiB 应用预算。

# 值班录音分卷快照演示

音频块与定位索引分别追加到两个本地文件（模拟分卷存储），Flask 提供快照网页与
REST API。快照在已开写录音完成两卷后才定下共同恢复点，分卷流式复制（内存恒定、
可暂停、可注入第二卷失败），两卷都复制成功后才原子替换下载包。

## 目录结构

```
app/
  storage.py        # 双分卷存储引擎：两阶段写入、pending、共同恢复点
  snapshot.py       # 快照管理器：等待恢复点、流式复制、暂停/失败注入、原子发布
  retrieval.py      # 单条录音取件：现用卷优先、CRC 校验、回退到取件开始时的快照包
  web.py            # Flask 路由（API + 样例 WAV 生成）
  static/index.html # 快照网页控制台（含单条录音下载）
tests/
  smoke_test.py     # 端到端：交错写入 / 暂停 / 第二卷失败 / 下载包定位校验
  memory_test.py    # 复制内存不随卷大小增长（tracemalloc 白盒测量）
  retrieval_test.py # 单条取件：同编号分开选 / 损坏回退 / 无匹配副本 / 取件时换包
  retrieval_memory_test.py # 取件内存不随录音长度增长（tracemalloc 白盒测量）
Dockerfile
docker-compose.yml
requirements.txt
run_local.sh        # 无 Docker 时的本机试跑入口
```

## 分卷格式

| 文件 | 内容 |
| --- | --- |
| `data/volumes/audio.vol` | 只追加的音频字节（每条录音一个 WAV 块，顺序排列） |
| `data/volumes/index.vol` | 只追加的固定 64 字节定位记录 |

索引记录 `struct "<4s16sQQdI16x"`：魔数 `IDX1`、rec_id(16B)、音频绝对偏移、
块长度、时间戳、音频 CRC32、16B 保留。下载包里的每条索引都用“同包
audio.vol 内的 offset/length”定位，并附 CRC32 校验；manifest.json 再给一份
JSON 版索引和两卷 SHA256。

## 关键语义如何实现

1. **两阶段写入（音频写完可暂停，稍后补索引）**
   - `POST /api/recordings/begin`：音频追加进 `audio.vol`（fsync），元数据进内存
     `pending` 集合，**不写索引**。
   - `POST /api/recordings/finish`：把定位记录追加进 `index.vol`，移出 pending。
2. **快照等待两卷齐备再定共同恢复点**
   - 创建快照时先抓取当时的 pending 集合（token），`wait_pending` 只等这批录音；
     等待期间新开写的录音不属于本快照，只进后续快照。
   - 恢复点 = index 前 N 条完整记录；audio 截断点 = 最后一条索引的
     `offset+length`，尾部未建索引的音频不入包。
3. **复制可暂停，新录音照常写完**
   - 后台线程按固定 64KB 缓冲分块流式复制恢复点区间（`limit` 复制前已固定），
     每块经门控锁检查暂停事件；`pause()` 与“检查+写块”互斥，pause 返回后保证
     不再落字节。暂停期间新录音照常写两卷，但因 limit 固定，只进后续快照。
4. **内存不随卷大小增长**
   - 复制、SHA256、tar 打包全部固定缓冲流式处理；`tests/memory_test.py` 实测
     卷扩大 4 倍时复制期间 Python 堆峰值增量不变（约 140KB）。
5. **两卷都成功才替换下载包**
   - 成功后先写 `staging/` 与 `snapshot.tar.gz`，再用 `os.replace` 原子切换
     `current` 符号链接。失败作业只保留 staging 供排查，发布点不动。
6. **第二卷复制失败注入**
   - `POST /api/snapshots?fail_second_volume=1`：第一卷正常复制，第二卷在完成前
     抛错，作业 failed，上一份完整快照仍可从 `/download` 下载。

## 单条录音下载（取件）

网页“单条录音下载”卡片列出 `index.vol` 中所有已完成录音。每条以
**索引序号（position）** 标识，`rec_id` 相同的多条录音也按序号分开选、分别下载。

取件规则（`app/retrieval.py`）：

1. **读现用音频卷**：按记录 `offset/length` 定位 `audio.vol`，分块读完整段并算
   CRC32。文件读不全（记录越界/短读）或 CRC32 与索引不符时，才进入回退。
2. **回退范围**：只查“**取件开始时** `current` 指向的那份快照包”，不搜索更早或
   更新的快照。包内必须存在**同序号且 64 字节索引记录逐字节相同**的副本，且
   该副本整段音频 CRC32 与记录一致。取件开始后即使发布了新快照，本次取件仍
   使用开始时钉住的那份包（`prepare_download` 先取 current 再校验，传输阶段
   只读已打开的旧包）。
3. **交付前校验**：两种来源都在发出响应头之前把“将要交付的整段音频”读完并
   校验 CRC32；校验通过才返回 200 并带
   `X-Recording-Source: live|snapshot`、`X-Recording-Snapshot: <快照id>` 等响应头。
   响应体按固定块（`RETRIEVE_CHUNK_BYTES`）流式发出，发送时再算一遍 CRC32，
   与校验值不一致则中断连接，不交付坏音频。
4. **两处都取不到**：返回 503，`error` 分别说明现用卷的原因与快照包的原因；
   网页只展示这些原因，不提供下载。
5. **内存不随录音长度增长**：现用卷按 `read(length)` 分块读；快照包以
   `tarfile` 流式读取 `audio.vol` 成员后顺序读完；快照包结构索引（index.vol）
   按 64KB 分块解析并缓存（按包路径+mtime+size 失效），不整包读入内存。
6. **不影响写入与发布**：取件不持存储写锁、不修改任何文件，因此取件期间仍可
   `begin/finish` 写录音、发布新快照。列表接口只做边界检查（不逐条算 CRC），
   下载时再对选中录音做整段校验。

网页每行标注“现用卷 / 快照包（待下载时校验）”；实际下载后以服务端响应头为准
标注该次取件来源（现用卷或快照包 id）。两处均不可用时行内直接显示原因。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

数据存于命名卷 `recorder-data`（容器内 `/data`），容器重建后分卷与已发布快照
保留；启动时若 `current` 链接丢失会自动指向仍存在的最新快照。

## 无 Docker 环境的本机试跑

```bash
./run_local.sh                 # 默认数据目录 ./local-data，端口 8000
```

冒烟测试需要服务以测试开关启动（仅测试用，容器默认不开）：

```bash
ENABLE_TEST_RESET=1 \
COPY_CHUNK_BYTES=512 COPY_CHUNK_DELAY_S=0.02 \
RETRIEVE_CHUNK_BYTES=4096 RETRIEVE_CHUNK_DELAY_S=0.05 \
DATA_DIR=./local-data ./run_local.sh
# 另开一个终端：
python3 -I tests/smoke_test.py                 # 端到端冒烟（56 项断言）
python3 -I tests/retrieval_test.py             # 单条取件（52 项断言；数据目录默认 /tmp/e2e/data）
python3 -I tests/memory_test.py /tmp/memtest-data
python3 -I tests/retrieval_memory_test.py /tmp/retrieval-memtest
```

`retrieval_test.py` 默认数据目录是 `/tmp/e2e/data`，用 `DATA_DIR=./local-data`
跑服务时把第二个参数传成 `./local-data`。取件测试会直接改坏分卷/快照包来
制造损坏场景，请使用独立测试数据目录。

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 分卷与快照根目录 |
| `ENABLE_TEST_RESET` | 未设置 | 为 `1` 时开放 `POST /api/test/reset` 清空数据 |
| `COPY_CHUNK_BYTES` | `65536` | 复制缓冲块大小（测试可调小以放大暂停窗口） |
| `COPY_CHUNK_DELAY_S` | `0` | 每复制一块后的延迟秒数（仅测试减速用） |
| `RETRIEVE_CHUNK_BYTES` | `65536` | 取件校验/传输的读取块大小（只影响并发窗口，不影响内存量级） |
| `RETRIEVE_CHUNK_DELAY_S` | `0` | 取件每读一块后的延迟秒数（仅测试放大“校验/传输中途”窗口） |

`/api/test/reset` 未启用开关时返回 403；生产容器不设置该变量，端点不可用。

## HTTP API 摘要

| 方法/路径 | 作用 |
| --- | --- |
| `GET /` | 快照网页（状态、两阶段写入、暂停/恢复、失败注入、下载） |
| `GET /api/state` | 分卷大小、恢复点、pending、全部作业、当前下载包 |
| `POST /api/recordings/begin` | 写样例录音音频块（body 可带 `rec_id`(≤16 ASCII)、`duration_ms`） |
| `POST /api/recordings/finish` | 补写定位索引（body: `{"rec_id": "..."}`） |
| `POST /api/snapshots[?fail_second_volume=1]` | 创建快照作业（返回 202） |
| `POST /api/snapshots/<id>/pause` / `resume` | 暂停/恢复复制 |
| `GET /api/snapshots/<id>` | 查询作业（进度、恢复点、错误） |
| `GET /download` | 下载当前完整快照 `snapshot-<id>.tar.gz`（无快照时 404） |
| `GET /api/recordings` | 已完成录音列表（序号、rec_id、长度、CRC32、两处来源可用性与原因） |
| `GET /api/recordings/<position>/download` | 单条录音下载（现用卷优先，失败回退取件开始时的快照包；两处均不可用 503） |
| `POST /api/test/reset` | 仅测试用清空数据（需 `ENABLE_TEST_RESET=1`，否则 403） |

下载包内容：`audio.vol`、`index.vol`、`manifest.json`（含恢复点、卷 SHA256、
JSON 版索引）。

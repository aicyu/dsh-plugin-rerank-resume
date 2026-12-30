# 重排模型续传与通用下载加速

DSH 插件 `@aicyu/dsh-plugin-rerank-resume`，版本 `1.3.0`。当前已在 **DSH `0.4.0-rc.1` 的 Desktop 运行时**安装并实测：Host 工具可用，认证进度接口返回运行中作业的实时遥测，Web 输入框底栏的进度胶囊已显示文件名、百分比环、速度，并向辅助技术提供含 ETA 的摘要；点击胶囊会打开实时更新、不会被右侧边栏遮挡的下载详情面板。`engines.dsh` 要求 `^0.4.0-rc.1`，`engines.node` 要求 `>=22`。1.2.0 在原有 Host 工具之外加入 Web 输入框底栏的实时下载进度；1.2.1 修复 Host 路由从未注册的问题，并增加真实 Cordis 作用域注入的回归测试；1.3.0 加入点击展开的下载详情与键盘/点外关闭。升级后刷新已打开的界面加载新客户端入口，若 Host 仍返回旧版进度字段则完全重开 DSH 以重载 Host 模块。

发布包使用 npm registry 包名 `@aicyu/dsh-plugin-rerank-resume`，通过 DSH 的插件管理安装即可。该包为零运行时依赖的单插件发布包，不包含 `tests/`、构建脚本或本地缓存；完整验证请在插件仓库中运行测试。

它保留原 `resume_rerank.py` 的一次精排模型续传成果，并把这套思路泛化为 DSH 任务可调用的通用 HTTP(S) 下载执行器：

- **`rerank_resume`**：只处理本地 kb-rag 的 `BAAI/bge-reranker-base` 权重缓存，继续提供状态检查、后台续传和 SHA-256 校验。
- **`download_accelerated`**：面向 DSH 任务中任意 **HTTP(S)** 常规下载，按目标文件建立检查点，支持 Range 多连接、分块续传、有限重试、可选 SHA-256 和后台作业。
- **任务路由规则**：插件启动时注册 system prompt 段落 `tool:download_accelerated`，告诉模型需要下载文件时优先调用 `download_accelerated`，而不是直接用 `curl`、`wget`、`Invoke-WebRequest`、`requests` 或 `httpx`。

> **自动化边界**：这是“模型在任务中自动调动插件”的方案。工具和路由规则都会随插件启用，无需用户在任务中逐条输入命令；但它不是操作系统、浏览器或网络层透明代理，**不会拦截或改写** `curl`、`wget`、pip、kb-rag 内部子进程、浏览器或其他 SDK 已发出的下载。模型仍可能因能力或来源限制而退回普通下载方式。

## 1. 原 `resume_rerank.py` 任务总结

- 目标：本地 kb-rag 的 `BAAI/bge-reranker-base` 权重 `model.safetensors`，预期大小 **1,112,206,140 字节**，SHA-256 `ced967c45fd1902eb92716c9ceeca7c95a936770ea9db611f5a841b926e33fbd`。
- 原始环境中的 Hugging Face 缓存位于 `D:\kb-rag-data\models\huggingface\hub\models--BAAI--bge-reranker-base`。续传从 HF 留下的 `.incomplete` 前缀开始，用 12 路 HTTP Range、4 MiB 分块补齐。
- 本次记录：新增下载 **508,499,480 字节**，完成 **122/122 块**，耗时 **458.0 秒**，平均约 **1.06 MB/s**；据此当次起点为已有 **603,706,660 字节**。
- 已核验正式 blob 大小与 SHA-256 一致；快照 `model.safetensors` 已链接到 blob，本次对应的 `.db17a80e.incomplete` 已消失。缓存中另有 `134,150,485` 字节的旧 `.6a3e5604.incomplete`，属于其他尝试，插件不删除非空旧 incomplete。

这次实现不是简单的“多线程重试”。它持久化每个已完成分块，成功写入磁盘后才登记；正式先生成到目标文件同目录的 `.part`，再通过校验和原子替换完成落位。通用下载器复用了相同原则，但实现是完全独立的 Node.js 模块，不再依赖原模型的 Python 环境。

## 2. DSH 中怎么用

### 2.1 自动路由

启用后，新任务里说“下载这个文件到……”或“续传刚才那个下载”，模型会看到 `download_accelerated` 工具与路由策略。正常执行顺序是：

1. 模型调用 `download_accelerated`，传 `action="start"`、来源 `url`、绝对 `destination`。
2. Host 校验参数，派生一个 detached 后台 Node worker，立即返回作业 ID。
3. 任务可用 `action="status"` 查询；也可在 `start` 时给 `wait_seconds` 短暂等待。等待超时只返回当前进度，不取消下载。
4. 若网络中断，再次 `start` 相同 `url` 与 `destination`；来源支持安全续传时只补缺失块。

已有工具调用中途不会被“接管”；全新任务或下一次模型步骤才按路由规则选择它。

### 2.2 工具参数

| 字段 | 说明 |
| --- | --- |
| `action` | 必填。`start` 启动/续传；`status` 查询一个作业；`cancel` 请求停止并保留检查点；`list` 查看最近作业。 |
| `url` | `start` 必填。完整的 `http://` 或 `https://` URL。 |
| `destination` | `start` 必填的最终文件路径，推荐绝对路径。`status`/`cancel` 也可用它定位；相对路径按 `config.workspaceDir` 或当前工作目录解析。 |
| `job_id` | `start` 返回的 32 位作业 ID，用于 `status`/`cancel`。 |
| `wait_seconds` | `start`/`status`/`cancel` 可等待 0–60 秒；超时不取消后台任务。 |
| `overwrite` | 默认 `false`。目标已存在时拒绝覆盖；只有显式 `true` 才允许在校验通过后替换旧文件。 |
| `sha256` | 可选，64 位十六进制。给定后只有实际哈希匹配才落位到目标；不匹配则目标不被替换。 |
| `headers` | 可选对象，用于认证等额外请求头。请求文件只供 worker 消费一次并立即删除；状态和日志不保存请求头。 |
| `workers` | 可选并发 Range 连接数，1–32，默认配置或 8。 |
| `chunk_bytes` | 可选分块大小，1 KiB–64 MiB，默认配置或 4 MiB。 |
| `max_retries` | 每块失败后重试次数，0–20，默认配置或 6。 |
| `limit` | `list` 最多返回 1–100 条，默认 20。 |

典型任务表达：

- “把 `https://example.com/data.tar.zst` 下载到工作区的 `downloads/data.tar.zst`，完成后告诉我。”模型应调用 `start`，并在需要时等待或查询。
- “刚才的下载断了，继续那个任务。”模型用 `action="status"`/`list` 找到作业，再 `start` 相同来源与目标续传。
- “取消那个 4 GiB 的下载，保留已下载部分。”模型调用 `cancel`，之后可在同一路径 `start` 续传。

也可以直接读取状态：`status` 未给 `job_id`/`destination` 会报错；查看所有作业请用 `list`。`destination` 对应的作业以最终解析后的绝对路径为键，因此续传时最好保持绝对路径不变。

### 2.3 状态与结果

`state.json` 会记录状态、模式、总大小、已落盘字节/块、已接收字节、在途分块、实时/平均速度、预计剩余时间、重试次数、进程 PID、是否跨次可续、ETag 校验器、错误码、SHA-256 等信息。工具渲染为中文进度卡，列出作业 ID、目标、来源、模式、已接收进度、实时速度/ETA、在途分块与下一步。

Web GUI 在每个会话的输入框底栏显示紧凑的下载状态胶囊：圆环进度、文件名（或下载项数）、实时速度。未知总长时只显示实时速度而不误报卡顿；SHA-256 校验阶段显示不确定环，不把下载字节进度冒充校验进度；只有正在流式下载且超过 3 秒没有新遥测时才可见地显示“等待新数据”。卡顿或重试期间不显示过期速度或 ETA，窄屏会隐藏速度辅助位。点击胶囊打开下载详情面板，实时显示状态、进度、已下载/总大小、实时速度、可用时的 ETA、传输方式、已完成分块与并发连接；有值时还显示重试次数、已复用数据和错误码。面板通过 `popover="manual"` 置于浏览器 top layer，不会像旧版固定定位面板那样被右侧边栏覆盖；打开时焦点留在触发按钮，可用 ×、Esc 或点击面板外关闭，× 和 Esc 关闭后焦点回到胶囊。悬停胶囊仍保留原生摘要提示。完成、失败、取消或中断结果会短暂停留约 20 秒。浏览器有活动任务时每秒、空闲时每 3 秒轮询同源认证接口 `/api/dsh-rerank-resume/download-progress`；请求 5 秒超时，连续 3 次失败后隐藏。该接口只返回展示所需字段，不暴露 URL、请求头、完整目标路径或状态目录。没有下载任务时不占空间。Host 未提供 Web 服务时自动跳过注册，工具本身不受影响。

- `ranged`：来源支持 Range 且给出总长。worker 按块并行，成功块 `fsync` 后原子写检查点。
- `single`：来源不支持 Range 或总长未知，自动降级为单连接 GET；**不支持跨次续传**。
- 跨次安全续传还要求源校验器稳定，使用强 ETag 或 Last-Modified；只是本次多连接成功，不代表重启后一定能复用旧块。源变化时 worker 会识别并重新下载。
- 如果 worker 意外退出而状态仍为运行中，Host 把显示状态改为 `interrupted`；再次 `start` 会依据检查点决定续传或从头开始。
- `cancel` 会写入取消标记；worker 在下一个检查点退出并保留已完成 Range 块。若正卡在某次网络 I/O，可能要等该请求返回或超时后才停止。
- `integrity_mismatch`：实际 SHA-256 与期望不符，目标路径不被占用，坏的分块保留到下一次 `start`，但下一次会从头重置坏检查点。原始 `rerank_resume` 的校验逻辑与此独立。

## 3. 通用下载器的工作方式与边界

- 仅支持普通 **HTTP(S)** 单文件下载；不是 BitTorrent/磁力链工具，不处理本地文件、`ftp://` 或其他虚拟协议。
- 先发 `Range: bytes=0-0` 探测。来源返回正确 `206`、总长可确定才进入并发；不满足条件就退回单 GET，不会假装加速或支持续传。
- 默认 8 路、4 MiB/块、每块最多 6 次重试。真实速度由来源、网络、服务器限流和连接数共同决定；工具不能绕过认证、付费墙或风控，也不做 TLS 中间人解密。
- 最终文件先在目标同目录以 `.part` 形成，不直接往最终路径写。无 SHA-256 时也会验证 Range 长度等结构信息，并校验源 ETag/Last-Modified 在运行中一致；但**需要端到端内容保证时应在 `start` 传 `sha256`**。
- 默认不覆盖已有文件。`overwrite=true` 时仍先把新文件下到独立 part，成功后才备份旧目标并替换；失败不会拿半成品覆盖原文件。
- 请求头可能含凭据：传给 worker 的临时请求文件权限尽量收紧、用后立即删除；状态/日志不保存 headers，URL 的 `token`、`sig` 等敏感查询参数会脱敏。用户自己仍应避免把凭据贴进对话正文。
- worker 是独立 Node 进程，不依赖当前 DSH 工具调用一直挂起；DSH 退出后它原则上仍可继续。它是本机普通用户进程，不是系统服务，机器重启后没有守护进程自动拉起，但已完成检查点仍可用于下次 `start`。

## 4. 配置与运行数据

插件行配置（profile 的 `cordis.patch.yml` 中 `rerank-resume` 的 `config`）可分别覆盖两套设置，互不混用：

| 字段 | 默认 | 作用 |
| --- | --- | --- |
| `downloadStateDir` | `<DSH_HOME>/download-accelerator` | 通用下载作业根目录；也受 `DOWNLOAD_ACCELERATOR_STATE_DIR` 环境变量影响。 |
| `downloadWorkers` | `8` | `download_accelerated` 默认并发，1–32。 |
| `downloadChunkBytes` | `4194304`（4 MiB） | 通用下载分块，1 KiB–64 MiB。 |
| `downloadMaxRetries` | `6` | 通用下载每块重试，0–20。 |
| `downloadRetryBaseMs` | `500` | 重试退避基数。 |
| `repoDir` | 上述精排模型 HF 缓存目录 | 仅 `rerank_resume` 使用。 |
| `stateDir` | `<DSH_HOME>/rerank-resume` | **仅原 `rerank_resume` 状态**；不会控制通用作业目录。 |
| `pythonPath` | 自动解析原 kb-rag 环境 | 仅原模型 worker。 |
| `url` | hf-mirror 的精排模型权重地址 | 仅模型下载，不会变成通用源配置。 |
| `workers` / `chunkBytes` / `maxRetries` | `12` / 4 MiB / `6` | 仅原 `rerank_resume` worker；通用下载请用带 `download` 前缀的字段。 |
| `workspaceDir` | 当前任务工作目录 | 可选，用于解析相对目标路径；优先传绝对路径。 |

通用目录布局：

```
<downloadStateDir>/
  requests/                 # 待 worker 消费的临时启动请求，含凭据时不落日志
  jobs/<jobId>/
    state.json              # 原子更新的作业检查点/结果
    data.part               # 仅下载中存在的分块数据文件
    worker.lock             # worker 存活期间锁，含 PID
    cancel.flag             # 取消请求
    worker.log              # 文本日志（不记录请求头）
```

状态目录按目标路径的哈希索引，不按模型名；同一目标同一时间只允许一个 worker。不同目标可并行，但总带宽由机器、网络与来源共同限制。

## 5. 文件

- `index.js`：Host 入口；注册 `rerank_resume`、`download_accelerated`、system prompt 路由段落与认证的进度只读接口，保留原精排模型状态逻辑。
- `download_host.mjs`：通用工具的参数校验、后台启动、状态等待、取消与卡片渲染。
- `download_worker.mjs`：零第三方依赖的 Node 下载引擎/CLI；Range 并发、fsync 检查点、校验、原子落位。
- `client.js`：DSH Web 客户端入口；在 `conversation.composer.dock` 显示下载胶囊，点击展开 top-layer 实时详情，带中英文文案、焦点与清理逻辑。
- `resume_worker.py`：原精排模型专用续传 worker（标准库实现）。
- `locale/*.json`：中英文插件名称与说明。
- `tests/plugin_smoke.mjs`：原模型测试 + 双工具与 prompt 注册检查。
- `tests/download_worker.test.mjs`：本地 HTTP 服务的并发、失败续传、校验失败重置、单连接降级、覆盖保护测试。
- `tests/download_host.test.mjs`：Host 参数校验、后台自动调动、旧失败状态不被误当新结果、取消/续传、敏感头不写入状态测试。
- `tests/download_progress.test.mjs`：实时遥测字段、最小化浏览器投影、敏感字段不泄露、终态短暂保留、校验/卡顿/重试不传过期遥测及缺失产物不报成功测试。
- `tests/client_progress.test.mjs`：Web 胶囊的双语字典、未知总长、校验不确定态、卡顿可见性、过期 ETA 抑制、点击详情字段安全投影、top-layer 展示及终态错误码测试。
- `tests/test_resume_worker.py`：原模型续传与校验测试。

## 6. 验证与排障

在插件目录运行：

```powershell
& 'C:\Program Files\nodejs\node.exe' tests/plugin_smoke.mjs
& 'C:\Program Files\nodejs\node.exe' tests/download_worker.test.mjs
& 'C:\Program Files\nodejs\node.exe' tests/download_host.test.mjs
& 'C:\Program Files\nodejs\node.exe' tests/download_progress.test.mjs
& 'C:\Program Files\nodejs\node.exe' tests/client_progress.test.mjs
python -m unittest discover -s tests -v
```

也可用 `npm run test:download` 跑五个 Node 套件。本机在受限环境里 `node --test` 的 runner 启动子进程可能报 `spawn EPERM`；直接以 Node 执行上述测试文件即可，文件内部用 `node:test` 断言。通用进程测试会让真实 detached worker 下载本地随机数据并校验字节，不使用公网大文件。

排障顺序：

1. `download_accelerated(action="list")` 找作业与状态目录；再 `status(job_id=...)` 看 `mode`、`errorCode`、`message`。
2. 目标已存在却被拒绝：确认是否需要替换；只有确定可覆盖才传 `overwrite=true`。
3. `failed`/`cancelled` 且 `resumable=true`：再次 `start` 同一 `url`/`destination`。若来源未给稳定校验器或降级成 `single`，会从头开始，这是来源能力边界。
4. `integrity_mismatch`：不要忽略；核对期望哈希或来源文件，再次 `start` 将丢弃坏的通用下载分块并重新下载。
5. 模型没调用加速器：确认插件启用、工具目录里出现 `download_accelerated`、system prompt 含该工具路由。**已启动的 curl/wget/pip 或其他程序下载不会被接管**；需要让模型重新发起下载任务。若必须覆盖非模型子进程下载，需要另做系统/网络层转发器，这不是本插件的实现范围。
6. 重排模型本身仍用 `rerank_resume`：`status` 查缓存，`start` 仅续传该模型，`verify` 重算权重 SHA-256；通用下载器不会修改它的 HF 缓存状态。
7. 网页底栏没有进度胶囊：确认插件配置已设为新版本且页面在升级后刷新过。胶囊只在有作业运行时（或终态 20 秒内）出现；没有任务时隐藏是正常行为。若工具卡有进度而胶囊没有，先查看 DSH Desktop 的开发者工具 Console：反复出现同源 `/api/dsh-rerank-resume/download-progress` 的 `404 (Not Found)`，说明 Host 端路由没有注册。`ctx.webServer` 必须经由 `ctx.inject(['webServer'], webCtx => ...)` 获得；在根 Context 上直接读取会报 `cannot get property "webServer" without inject`，并让整个插件激活失败。1.2.1 已修复此问题。若是 `401 Unauthorized`，则是登录态或主机来源问题，不是路由缺失。
8. 点击胶囊没有详情、或详情右侧被遮住：先刷新页面加载 v1.3.0 的客户端入口。详情必须声明 `popover="manual"` 并由 `showPopover()` 放入 top layer；仅提高普通 `z-index` 无法跨过侧边栏自身的堆叠上下文。若旧版只显示标签、看不到数值或右上角 ×，通常就是面板伸出会话栏后被右侧栏覆盖，这不是进度接口缺字段。

升级历史：v1.1.0 新增通用下载第二工具、路由段落和两套 Node 测试；v1.2.0 新增下载 worker 实时遥测、工具卡片速度/在途分块与 Web 底栏进度胶囊；v1.2.1 用 Cordis 作用域注入注册认证进度路由，修复桌面客户端能加载胶囊但轮询全部 404 的问题，并补充相应回归测试；v1.3.0 为底栏胶囊加入点击展开的实时详情，使用浏览器 top layer 避免右侧边栏遮挡，并验证 ×、Esc、点外关闭与焦点返回。1.3.0 的 npm 发布包名从本地占位 `@dsh-local/dsh-rerank-resume` 改为 `@aicyu/dsh-plugin-rerank-resume`；插件行 ID、原 `rerank_resume` 工具/配置和 API 命名空间未改，无数据库或原模型检查点迁移。升级后需要刷新已打开的 Web GUI 以加载新增客户端入口；若 Host 仍返回旧版进度字段，完全重开 DSH 以重载 Host 模块。

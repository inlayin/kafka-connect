# Kafka Forge · 车端数据发送台

暗黑风格的 Kafka 桌面客户端，基于 **Rust（Tauri 2 + rdkafka/librdkafka）** 与原生 HTML/CSS/JS 构建。面向车端 JSON 报文压测与联调：多车辆并发发送、一辆车固定一个分区、可编辑并循环发送多条报文、实时进度与停止控制，以及 Kafka 消息查看。

![Kafka Forge 发送中心](docs/screenshot-send.png)

## 功能特性

- **多车辆并发发送**：每辆车对应一个独立的异步发送任务，车辆之间并行；同一辆车内按「模板顺序 → 轮次」顺序发送，分区内顺序不乱。
- **车辆号 → 分区映射**：`车辆 n → 分区 n-1`。例如 1 车发分区 0，42 车发分区 41。发送前会校验主题分区数，分区不足时直接给出提示。
- **报文编辑**：支持多条模板（最多 256 条）、命名、新增/复制/删除、从文件导入 JSON/TXT、载入内置示例、压缩/格式化/校验、实时统计信号数与占位符数，以及编辑器内 `Ctrl+F` 查找（实时计数、匹配高亮、跳转定位）。
- **默认发送计划**：首次启动以及从旧版配置升级后不预选任何车辆，发送间隔默认 500 ms；至少手动选择一辆车后「开始发送」才可用。
- **报文目录模式**：可选择一个本地目录作为循环报文来源，程序读取其中的 `*.json` 文件（按文件名自然排序，忽略隐藏文件与子目录），每辆车按文件顺序循环发送；在编辑器中的修改会自动校验并写回对应 JSON 文件（仅合法 JSON 落盘），目录内容变化（新增、删除、外部修改）会通过带缓存的轮询自动同步。
- **循环发送**：可设置循环轮次（1–10,000,000 轮）或开启无限循环；可设置轮次间/报文间隔（0–3,600,000 ms）。
- **字段自动处理**：
  - 刷新时间：自动把顶层 `packKey`、`time` 更新为当前毫秒时间戳（仅当字段存在）。
  - 同步车辆号：自动把顶层 `train_id` 写成 5 位车号，例如 42 车写成 `"00042"`。
- **占位符**：`{{vehicle}}`（车号，数字）、`{{vehicle5}}`（5 位补零车号）、`{{partition}}`（分区号）、`{{now_ms}}`（当前毫秒时间戳），可放在字符串或数字位置。
- **发送控制与观测**：开始/停止、Esc 快捷停止、已送达/失败/尝试/速率统计、总进度条、每辆车进度表、失败原因日志；关闭或刷新窗口不影响后台任务，重新打开页面会同步当前任务状态。
- **Kafka 消息查看**：选择分区（留空为全部分区）、偏移方式（最新/最早）、条数与等待时间，查询后左侧列表、右侧查看完整 JSON 内容并支持复制；默认最新模式读取每个分区的尾部窗口，全局结果受条数上限约束（最多 500 条）。
- **连接设置**：Bootstrap Servers、Topic、Client ID、超时，保存并检测连接后会展示 Broker 与分区信息。
- **本地自动保存**：连接、模板、车号范围、循环参数、查看设置保存在 `~/.config/com.ouyu.kafkaforge/state.json`（Linux），下次启动自动恢复。

## 快速开始

### 直接运行（当前机器已构建）

```bash
cd /home/ouyu/project/hefei/kafka-connect
./run.sh
```

`run.sh` 会优先启动发布版 `src-tauri/target/release/kafka-connect`，不存在时回退到调试版 `src-tauri/target/debug/kafka-connect`，并为 Linux WebKitGTK 设置渲染兼容环境变量。需要图形桌面会话。

> 当前构建产物：
> - 调试版：`src-tauri/target/debug/kafka-connect`
> - 发布版：`src-tauri/target/release/kafka-connect`（已优化构建，推荐日常使用）

### 从源码构建

依赖：

- Rust 工具链（stable）
- CMake（`librdkafka-sys` 编译 librdkafka 需要）
- Linux 下 Tauri/WebKitGTK 开发库，例如 Debian/Ubuntu：

```bash
sudo apt install -y build-essential cmake pkg-config \
  libwebkit2gtk-4.1-dev libgtk-3-dev libayatana-appindicator3-dev librsvg2-dev
```

构建：

```bash
cd src-tauri
cargo build --release
cd ..
./run.sh
```

说明：本工作区当前的 Cargo 依赖缓存位于 `/home/ouyu/soft/rust/cargo`，构建时可使用 `CARGO_HOME=/home/ouyu/soft/rust/cargo`。系统当前没有全局 CMake（此前构建借用的临时工具已清理），重新编译前请先执行 `sudo apt install cmake`，或把可用 CMake 加入 `PATH`。直接运行已构建好的发布版程序不受影响。

### 打包 Linux 安装包

`cargo build --release` 只生成可执行文件，不生成安装包。生成安装包需要 Tauri CLI：

```bash
cargo install tauri-cli --version "^2.0.0" --locked
cd src-tauri
cargo tauri build --bundles deb        # 生成 .deb
# 或
cargo tauri build --bundles appimage   # 生成 .AppImage
```

产物位于 `src-tauri/target/release/bundle/deb/` 或 `src-tauri/target/release/bundle/appimage/`。本机需要有 `cmake`、WebKitGTK 开发库，以及对应的打包工具（`.deb` 需要 `dpkg-deb`，AppImage 需要 Tauri bundler 所需组件）。

### Windows 10/11 兼容性与安装包

应用代码使用 Tauri 2 + rdkafka，前端为静态 HTML/CSS/JS，未发现 Unix 专用调用或 Linux 写死路径；状态目录通过 `app_config_dir` 获取，在 Windows 上通常为 `%APPDATA%\com.ouyu.kafkaforge\state.json`。配置中已加入 Windows 安装包所需内容：

- `src-tauri/icons/icon.ico`（多尺寸图标）
- `bundle.targets: "all"`（按当前构建平台生成对应安装包）
- WebView2 的 `downloadBootstrapper` 安装模式（Win10 缺少 WebView2 Runtime 时安装程序会联网下载引导器）
- `bundleVCRuntime: true`（随安装包附带 VC++ 运行时 DLL）

**构建必须在 Windows 10/11 机器（或 Windows CI/虚拟机）上进行**，不支持直接从 Linux 交叉打包 MSI/NSIS。Windows 构建环境需要：

1. Rust stable MSVC 工具链，例如：

   ```powershell
   rustup toolchain install stable-x86_64-pc-windows-msvc
   rustup default stable-msvc
   ```

2. Visual Studio Build Tools 2019/2022，勾选「使用 C++ 的桌面开发」（MSVC、Windows SDK）；`librdkafka` 通过 CMake 编译，因此还需要 CMake（VS 自带或单独安装并在 `PATH` 中）。
3. Tauri CLI：`cargo install tauri-cli --version "^2.0.0" --locked`。
4. 联网环境：Tauri bundler 会下载 NSIS/WiX 工具（若失败请手动安装 NSIS / WiX Toolset）， `downloadBootstrapper` 也需要目标机器联网以补齐 WebView2。Win11 通常已内置 WebView2；Win10 可提前安装 Evergreen Runtime，或把配置改为 `offlineInstaller` 做完全离线安装包。

在 Windows PowerShell 中构建：

```powershell
cd kafka-connect\src-tauri
cargo tauri build --bundles nsis   # 生成 NSIS 安装程序 .exe
cargo tauri build --bundles msi    # 生成 WiX .msi 安装包
```

产物位于 `src-tauri\target\release\bundle\nsis\` 和 `src-tauri\target\release\bundle\msi\`。Windows 上直接运行安装包或 `src-tauri\target\release\kafka-connect.exe` 即可，不需要 `run.sh`（`run.sh` 仅用于 Linux 启动）。

说明：当前配置已完成跨平台整理，但本项目尚未在真实 Windows 环境执行过编译和安装包实测；在 Linux 环境中也未安装 Tauri CLI，因此 `.deb` 尚未实际产出。

### GitHub Actions 自动构建安装包

工作流文件：`.github/workflows/build-installers.yml`。将项目推送到 GitHub 后生效：

- **触发方式**：推送到 `main` / `master`、提交 Pull Request、手动 `workflow_dispatch`，以及推送 `v*` 标签。
- **并行构建**：
  - `build-linux`（`ubuntu-22.04`）：安装 WebKitGTK/CMake 等依赖后构建 `.deb` 与 `.AppImage`。
  - `build-windows`（`windows-latest`）：使用 MSVC 工具链构建 NSIS 安装程序 `.exe` 与 WiX `.msi`。
- **产物下载**：每次运行结束后，在 Actions 运行详情页的 **Artifacts** 中可以下载 `kafka-forge-linux` 和 `kafka-forge-windows`（保留 14 天）。
- **自动发布**：推送 `v*` 标签（例如 `git tag v1.0.0 && git push origin v1.0.0`）后，`release` 任务会把两类安装包上传到对应的 GitHub Release（自动生成 Release Notes）。
- **无需额外密钥**：使用系统自带的 `GITHUB_TOKEN`，工作流只申请 `contents: write` 用于创建 Release。安装包默认未签名；Windows 用户首次运行可能看到 SmartScreen 提示，后续如需签名可再配置证书 Secrets。

说明：该工作流已通过 `actionlint` 静态校验；首次通过标签触发时请在 Actions 日志中确认 Linux AppImage 与 Windows MSI 打包步骤。

## 使用说明

### 1. 连接设置

1. 在左侧「连接设置」填写 `Bootstrap Servers`（如 `localhost:9092`）、`Topic`、`Client ID` 和超时时间。
2. 点击「保存并检测连接」，确认结果中分区数 ≥ 需要发送的最大车号。
3. 若连接的是本机单机 Kafka 且 Broker 通告 `localhost`，程序在检测到全部 Bootstrap 地址均为回环地址时会自动设置 `broker.address.family=v4`，避免 IPv6 解析导致连接失败。

当前版本面向 **PLAINTEXT** 内网 Kafka；尚未在界面中暴露 SASL/SSL 参数。如需鉴权集群，可在 `src-tauri/src/kafka_service.rs` 的 `producer_config` / `consumer_config` 中补充对应 `librdkafka` 配置项。

### 2. 报文模板

- 点击「从文件导入」可选择 `*.json` / `*.txt` 文件，或用编辑器直接粘贴、修改报文。
- 「载入示例」会加载内置的 27,950 个信号、约 499 KB 的 `packKey/signals/time/train_id/p_id` 示例，即与本项目数据格式一致的完整报文。
- 可点击「+ 新建」维护多条模板；一次发送中，每辆车每一轮会依次发送每条模板各一次。
- 「校验」会检查 JSON 合法性；编辑器底部还会显示信号数、占位符数。注意占位符是**双花括号**，例如 `{{vehicle}}`，不是单花括号。
- 在编辑器中按 `Ctrl+F` 打开查找栏：输入即匹配并高亮可见结果，`Enter` / `Shift+Enter` 或箭头按钮跳转并滚动定位，`Esc` 关闭查找并把焦点还给编辑器；查找框内的按键不会触发发送或停止。
- 发送进行中编辑器会被锁定，需停止任务后再修改。

#### 报文目录模式（一个目录 = 一组循环报文）

![Kafka Forge 报文目录模式](docs/screenshot-directory.png)

- 在「报文内容」头部点击「选择目录」，选中一个目录后进入目录模式：顶部显示目录路径与文件数，编辑器的标签页切换为该目录下的 JSON 文件，顺序按文件名自然排序（例如 `1.json`、`2.json`、`10.json` 而不是字典序）。
- 目录模式下，每辆车每一轮按文件名顺序依次发送全部文件；该顺序与「循环轮次 / 无限循环 / 报文间隔」组合生效。目录模式禁用「新建 / 复制 / 删除 / 从文件导入 / 载入示例」，报文文件名不可修改。
- 直接修改编辑器内容后，约 0.65 秒无输入即自动校验并写回源文件（仅当 JSON 合法时写回，写入采用临时文件 + 重命名的原子替换）；非法 JSON 会保留未保存标记并阻止发送，修正后自动落盘。
- 目录每 1.5 秒轻量轮询一次，底层带文件元数据缓存：只有新增/删除文件或文件修改时间、大小变化的文件才会被重新读取，界面自动刷新标签页与内容；当前有未保存修改时不会应用外部变更。
- 「刷新」用于手动重新扫描；「退出目录」会先把已修改且合法的文件写回，再恢复进入目录前维护的本机模板，并清除目录记忆。目录路径会随配置保存，下次启动自动恢复；目录不可用（被删除、超过限制等）时自动回退到本机模板并给出提示。
- 限制：只读取目录顶层的 `*.json`（不递归子目录），最多 64 个文件，单个文件不超过 20 MB；所有文件都必须是合法 JSON 模板，否则发送会被阻止。

### 3. 车辆、循环与自动字段

- 首次启动或旧版配置升级后默认**不选任何车辆**，默认报文间隔为 **500 ms**。起始/结束车号设置后点击「应用范围」，或直接点击车辆网格中的 P 标签（01/P0、02/P1 … 42/P41）单独切换；车号范围 1–512。
- 循环轮次与间隔仅在未开启「无限循环发送」时可编辑；开启无限循环后，右侧显示「持续发送 · 手动停止」。
- 顶部统计的「已送达 / 失败 / 尝试 / 速率」实时更新；停止按钮或 `Esc` 可终止任务。停止在报文发送与间隔等待的边界生效，不会强制中断一条已经发出的请求。
- 示例报文无占位符时，会复用已解析的 JSON 再渲染，避免对 28k 信号反复解析；开启自动字段后每辆车仍会得到独立的 `train_id` / 时间戳。

### 4. 消息查看

- 左侧「消息查看」，选择分区（不选即全部）、偏移方式（最新/最早）、条数和等待时间。
- 点击「查询消息」，左侧展示消息列表，右侧格式化展示 JSON 详情；支持复制完整消息内容。
- 最新模式每分区读取尾部窗口 `[high - limit, high)`，全局总条数仍受 `limit` 限制；查看不会提交消费组偏移。

### 5. 快捷键

- `Esc`：发送进行中时停止当前任务。
- `Ctrl+F` / `⌘+F`：在报文编辑器中打开查找栏；`Enter` / `Shift+Enter` 下一个 / 上一个匹配，`Esc` 关闭查找。
- `Ctrl+S` / `⌘+S`：立即保存当前配置到本地。

## 数据格式

内置示例文件：`samples/kafka-message.sample.json`，结构如下（`signals` 内含大量键值对）：

```json
{
  "packKey": "1798611954276",
  "signals": { "30000811050": "0", "30000103461": "0" },
  "time": 1798611954276,
  "train_id": "00002",
  "p_id": "A8S"
}
```

（以上示例省略了 `signals` 中的其余键；实际报文请保持合法 JSON。）

发送时程序将每条模板内容解析为 JSON 并序列化为单行字符串（UTF-8）发送，Kafka 消息值即该 JSON 文本，无额外包装。你可以把真实报文替换为任意合法 JSON；占位符按上文规则替换，自动字段只修改顶层已存在的 `packKey` / `time` / `train_id` 字段。

## 并发与实现说明

- 发送核心位于 `src-tauri/src/kafka_service.rs`：`FutureProducer`（librdkafka）创建后，为每辆车 `tokio::spawn` 一个任务，显式指定 `TopicPartition`（`vehicle_partition(vehicle)`），等待每条消息的 delivery report 并校验实际写入分区与目标分区一致。
- 每辆车内部在模板/轮次间顺序发送，车辆之间并行；通过共享的 `CancellationToken` 在发送边界与等待边界响应停止。
- 进度通过 `send-progress` 事件推送并在后端保留最新快照，前端销毁重载后可通过 `get_active_send` 恢复展示。
- 模板解析与校验在 `src-tauri/src/template.rs`，含 6 个单元测试（示例保真、字符串/数字占位符、自动字段开关、非法 JSON/空内容等）；车辆映射测试位于 `src-tauri/src/models.rs`；报文目录扫描、缓存、自然排序、原子写回与安全检查位于 `src-tauri/src/message_dir.rs`，含 5 个单元测试。`cargo test --lib` 共 15 个单元测试通过。
- 报文目录能力由后端命令 `pick_message_dir`、`scan_message_dir`、`write_message_file` 提供：扫描时按规范化路径维护缓存，只有元数据变化的文件才重新读取；写回前校验文件名合法性与 JSON 合法性，使用临时文件 + 重命名原子替换，并拒绝目录穿越、隐藏文件与非 `.json` 文件。
- 消息查看在 `browse_messages` 中直接给 Consumer 分配分区并 `seek`，不加入消费组，支持分区筛选与 latest/earliest 两种读取方式。

## 项目结构

```
kafka-connect/
├── README.md
├── run.sh
├── docs/                      # 界面截图
├── samples/
│   └── kafka-message.sample.json   # 内置示例报文（27,950 个信号）
├── design/
│   └── app-icon.svg           # 应用图标源文件
├── ui/
│   ├── index.html             # 页面结构
│   ├── styles.css             # 暗黑主题样式
│   ├── app.js                 # 交互、状态、轮询与渲染
│   └── assets/                # 图标资源
└── src-tauri/
    ├── Cargo.toml
    ├── tauri.conf.json        # Tauri 窗口/打包配置（deb 目标）
    ├── build.rs
    ├── capabilities/
    ├── icons/
    ├── src/
    │   ├── main.rs
    │   ├── lib.rs             # Tauri 命令、运行状态、配置文件读写
    │   ├── models.rs          # 数据结构、校验、车号→分区映射
    │   ├── template.rs        # 模板校验、占位符、自动字段
    │   ├── message_dir.rs     # 报文目录扫描、缓存、原子写回
    │   └── kafka_service.rs   # 连接检测、并发发送、消息查看
    └── tests/
```

## 已验证场景

- 单元测试：`cargo test --lib` 15 个测试全部通过。
- 本地临时 Kafka（KRaft 单节点，42 分区）端到端实测：
  - 42 辆车向 0–41 号分区各发送 1 条，全部成功，逐分区校验 42/42 车辆映射正确。
  - 编辑模板修改 `hello` 字段后，发送 42 条；再以 2 轮循环发送 84 条，日志中偏移 0–4 均正确。
  - 无限循环开启后持续发送（3 秒约 3 轮 126 条），点击停止 / 光标离开开始按钮后点击停止均可快速终止。
- 一次性发送内置 499 KB、27,950 信号的真实格式示例给 42 辆车：全部成功；抽查分区 0 与分区 41 的最后一条消息，`train_id` 分别为 `00001` / `00042`，`packKey`/`time` 已刷新，JSON 完整且信号数保持 27,950。
- 新版默认值验证：旧版 `state.json`（`version: 1`，已选 42 辆车、间隔 1000 ms）升级后界面正确显示 0 辆车、间隔 500 ms，发送按钮禁用直到手动选择车辆。
- 报文目录模式端到端实测（Linux 发布版 + 本地 42 分区 Kafka）：
  - 测试目录含 4 个合法 JSON 文件，以及非 JSON 的 `readme.txt`、隐藏文件 `.hidden.json` 和子目录中的 JSON；自动恢复目录后只显示 4 个文件，并按 `01_first.json` → `02_second.json` → `03_added.json` → `10_last.json` 自然排序。
  - 在编辑器中将 `01_first.json` 改为合法 JSON 后约 0.65 秒自动写回磁盘，未保存圆点消失；输入非法 JSON 时底部报错、保留未保存标记且不写回，发送被阻止。
  - 外部修改 `02_second.json` 并新增 `03_added.json` 后约 1.5 秒内界面自动同步（依次显示 4 个文件，新文件出现在正确排序位置，修改后的内容在对应标签页生效），当前正在编辑的内容不被覆盖。
  - 「退出目录」后恢复进入目录前的本机模板与目录栏提示，`messageDirPath` 被清空。
  - 选择 1 车与 42 车，目录内 4 个文件、1 轮、间隔 500 ms：共 8 条发送全部成功。消费校验显示 1 车消息全部写入分区 0、42 车全部写入分区 41，各自偏移 0–3 均按文件顺序发送（`seq` 77/2/3/10，或 `speed` 77/999/300/30）；`train_id` 分别为 `00001` / `00042`，`packKey`/`time` 自动刷新，同车相邻消息时间戳间隔约 500 ms，两车并行发送；消息查看界面可读取并展示这 8 条消息。

## 已知限制与提示

- 仅提供 PLAINTEXT 连接配置，不含 SASL/SSL、Schema Registry 等扩展。
- 报文目录模式仅支持目录顶层的 `.json` 文件，最多 64 个、单个不超过 20 MB；所有文件均为合法 JSON 模板后才能发送。
- 当前仅实际构建并验证了 Linux 发布版可执行文件；Tauri 的安装包打包配置和 Windows 所需图标/运行时配置已补齐，但 `.deb`、`.AppImage` 以及 Windows NSIS/MSI 安装包尚未在对应环境实际生成和实测。
- 消息查看最多每次 500 条，按分区尾部或起始窗口读取，不提供全文检索或跨分区全局排序。
- 如果启动后出现空白窗口，通常是 WebKitGTK 的合成/DMABUF 渲染问题；`run.sh` 默认已设置 `WEBKIT_DISABLE_COMPOSITING_MODE=1`、`WEBKIT_DISABLE_DMABUF_RENDERER=1`，可手动覆盖。
- 本地配置文件位于 `~/.config/com.ouyu.kafkaforge/state.json`，删除该文件可恢复首次启动状态（默认连接与示例模板）。

## 500ms全量报文场景

模板及报文目录上限统一为256条，支持一次加载90秒、500ms间隔的181包序列。每个JSON文件仍是一包，文件名自然排序；目录子文件夹中的校验报告不参与发送。更新源码后需重新构建并重新启动程序。间隔为每包Kafka确认后等待的时间，500ms设置对应实际周期约为500ms加渲染及确认耗时；压测应记录实际送达速率。

本次验证：`cargo test --lib --offline`共16项通过（含181文件序列和超限拒绝）；`cargo build --release --offline`成功，前端JavaScript语法检查通过。未执行真实Kafka发送压测。

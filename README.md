# Antigravity System Proxy

**让 Antigravity 跟随 Windows 系统代理。** 开启时走当前代理，关闭时直连。切换端口不用重启应用，遇到卡顿也能查到连接停在哪一步。

**[下载 v5.35 安装包 · Windows 10/11 x64](https://github.com/ZC-TZ/Antigravity-SystemProxy/releases/download/v5.35/Antigravity-SystemProxy-Windows.zip)**　·　[安装与验证](#安装与验证)　·　[排查断流](#排查断流)　·　[升级](#升级)　·　[恢复原状](#恢复原状)　·　[版本记录](CHANGELOG.md)

**快速开始**　完整解压 ZIP → 退出 Antigravity → 双击 `install.cmd` → 从 **Antigravity (System Proxy)** 启动。

已有 Antigravity 和可用的系统代理即可。无需安装 Go 或 Python，通常无需管理员权限。工具不提供代理节点。

## 为什么用它

Windows 上的部分 Antigravity 版本已经能读取系统代理。如果你只需要登录和对话，官方入口一直可用，可以继续使用。这个工具适合经常切换网络、长时间运行 Agent，或需要查清断线原因的用户。

| 你遇到的情况 | 工具能做什么 |
| --- | --- |
| 切换系统代理后，不确定 Agent 是否跟上了 | 监听 Windows 设置变化，让新连接使用新路线。启动器同时为 Chromium 和遵守代理环境变量的子进程指定同一个本地入口 |
| 本机代理重启，Antigravity 恰好发起新连接 | 对符合条件的本机端口，在 TCP 尚未接通时最多补试两次，总预算 1.5 秒。已发出的模型请求不会因此被重放 |
| 正在生成回复或上传文件，担心换端口打断任务 | 默认只关闭路线已变的连接。可信的本机 HTTP 代理换端口时，可选让旧隧道和 WebSocket 限时继续传输 |
| Agent 卡住，分不清是排队、上游断线，还是连上后没数据 | v5.35 记录从异常到新连接到达、获准、建好、收到首批字节的四个时间点。退出后仍可查历史快照 |
| 不想让代理工具常驻或接管其他应用 | 随 Antigravity 启停，不写全局代理环境变量，不改 Windows 代理开关，不安装 HTTPS 解密证书 |

**升级实测**　在本地模拟服务上，从 v5.34 入口连续切换三次工作进程，4,068 次短请求全部完成，旧 CONNECT 和 WebSocket 仍能收到确认，32 MiB 上传校验一致。测试范围和延迟分布见[性能验证](performance-results.md)。真实网络中断仍可能打断生成。

## 安装与验证

### 首次安装

1. 保存任务并**完全退出 Antigravity**。如果还有旧进程，重新点快捷方式可能只会激活原窗口。
2. 下载上方的 **`Antigravity-SystemProxy-Windows.zip`**。在 Windows 文件资源管理器里右键选择「全部解压」。
3. 进入解压目录，双击 **`install.cmd`**。看到 `Installed for the current Windows user` 即安装成功。看到 `Installation failed` 时请先处理窗口中的错误。
4. 从桌面或开始菜单打开 **Antigravity (System Proxy)**。建议固定这个入口，尤其是 Antigravity 更新后。

> **保留原来的系统代理地址。** 继续用 Clash Party 等软件开关系统代理。本工具会读取 Windows 中的地址和端口。请勿把 Windows 系统代理指向转发器自己的端口（默认 `17891`），否则会形成回环。

安装器会查找 Antigravity，无法唯一确定时让你选择 `Antigravity.exe`。默认端口被占用时会自动选择空闲端口。安装器会备份受管快捷方式，将当前用户桌面和开始菜单中的普通 Antigravity 入口及匹配的快捷方式指向启动器，并建立带 `(System Proxy)` 的独立入口。它不修改 Antigravity 程序文件。

<details>
<summary>查看安装计划、指定应用位置或固定端口</summary>

在**解压目录**打开 PowerShell。只想预览时运行以下命令，它不会执行安装。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\install.ps1 -InspectOnly
```

需要指定应用时，把示例路径换成实际路径，保留双引号。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\install.ps1 -AntigravityPath "D:\Apps\Antigravity\Antigravity.exe"
```

只有需要固定转发器端口时才加 `-Port 17892`。手动指定的端口被占用时会报错，省略该参数可恢复自动选择。已有应用运行时，安装器不会强行迁移端口。先退出应用，再重新安装。

</details>

### 确认是否生效

保持 Antigravity 运行，发起一次正常对话。右键代理快捷方式，选择「属性 → 打开文件所在的位置」，在这个**安装目录**中打开 PowerShell。通常是 `%LOCALAPPDATA%\AntigravitySystemProxy`，以快捷方式的目标为准。

```powershell
$s = .\AntigravitySystemProxy.exe --status | ConvertFrom-Json
$s | Format-List revision, ready, application_following, port
$check = .\AntigravitySystemProxy.exe --application-check | ConvertFrom-Json
$check.process_check | Format-List observation, bridge_connections, matching_connections
```

| 看到的结果 | 表示什么 |
| --- | --- |
| `ready = True`、`application_following = True` | 转发服务已就绪，应用监护正在运行 |
| `bridge_observed` | 本次观察到 Agent 连接了转发器端口 |
| `system_endpoint_observed` | 本次观察到 Agent 连接了当前本机系统代理端口，可能使用原生代理 |
| `gateway_present` | 检查进程继承了企业网关设置，部分流量可能优先走网关 |
| 暂时没有可识别的连接 | 空闲时可能没有流量。重新发起请求后再看，必要时检查代理软件的连接记录 |

`--application-check` 也可在安装前从解压目录运行，不会启动转发服务。它只能观察当时的 TCP 端点，无法证明所有组件都走同一路线，或确认 Clash 最终选择了哪个节点。

## 日常使用

以后只需从 **Antigravity (System Proxy)** 启动。代理软件负责节点和分流，本工具负责让接入它的连接跟随 Windows **手动系统代理**。

| Windows 设置 | 新连接走向 |
| --- | --- |
| 系统代理开启 | 使用当前上游代理，命中例外则直连 |
| 系统代理关闭 | 直连。若所在网络无法直接访问服务，连接可能失败 |
| 运行中开关代理或更换端口 | 收到系统设置变更通知后刷新。通知不可用时约每 0.5 秒检查一次 |
| 临时读不到系统设置 | 运行中保留上次读到的设置，逐步延长重试间隔，最长 30 秒 |

**关闭应用后**，所有匹配进程退出并经过 30 秒宽限，转发器会等待已有连接结束再退出。期间应用自行重启会取消关闭。没有开机自启，重启电脑后仍从代理入口打开即可。应用运行时监护会尝试恢复异常退出的入口。

**对其他程序的影响**　启动器将代理参数和环境变量传给它启动的 Antigravity。独立启动的 Codex、浏览器等继续使用自己的网络配置。从 Antigravity 集成终端启动的工具可能继承这些变量。忽略代理参数和环境变量的组件不保证经过转发器。

<details>
<summary>支持的协议、例外规则与代理重启行为</summary>

- 支持 HTTP、HTTPS、SOCKS5 和 SOCKS5h 上游。HTTP(S) 支持 Basic 认证，SOCKS5 支持用户名密码。单独的 `host:port` 按 HTTP 处理。`socks://` 和 Windows 的 `socks=` 按 SOCKS5 处理，省略端口时默认 1080。明确的 `http=`、`https=` 条目优先。
- 回环地址、`localhost` 和 `.localhost` 子域始终直连。支持 `<local>`、域名通配符、IPv4/IPv6 CIDR、数字前缀及按协议限定的例外。CONNECT 按 HTTPS 规则处理。
- 不支持 PAC/WPAD、NTLM/Kerberos、SOCKS4 或 UDP。仅开启浏览器代理扩展无法设置 Windows 手动代理。握手失败不会自动回退为直连。
- TCP 补试仅适用于没有用户名和密码的数字回环代理地址，如 `127.0.0.1`、`[::1]`。连接一旦建立就不再补试。上游返回 407、502 或 503 时，请检查认证、代理和节点。
- 工具保留 `AGY_LLM_GATEWAY_PROXY_URL`，仅提示该变量是否存在。企业网络请遵循管理员设置。

</details>

## 排查断流

例如，Wi-Fi 恢复后 Agent 仍在等待确认。先看转发器是否收到上游数据，再看旧连接怎样结束、有没有后续连接。下面的命令在**安装目录**中执行。

```powershell
$d = .\AntigravitySystemProxy.exe --diagnostics | ConvertFrom-Json
$d.connect_signals.proxy
$d.connect_signals.direct
$d.connect_ends
$d.connect_followup | ConvertTo-Json -Depth 5
```

| 想知道什么 | 先看哪里 |
| --- | --- |
| 最近代理通不通 | `connect_signals.proxy` 和 `.direct` 分开统计最近约 60 秒的代理与直连事件。设置变更后重新采样，无额外探测请求 |
| 隧道为什么结束 | `connect_ends` 在双向转发结束后每条隧道归一类，区分 EOF、超时、网络异常、路由切换和退出 |
| 断线后有没有新请求 | `connect_followup` 观察特定套接字异常后 10 秒内同目标、同路线的新 CONNECT。看各阶段 `count`，再看耗时 |
| 卡在本机还是上游 | `admission_failed` 增加时先查本机排队和额度。`setup_failed` 增加时检查上游连接和代理握手。`waiting_first` 表示关联的隧道仍在等首批字节 |

**命令已发出但确认丢失时，先核实执行结果再决定是否重试。** HTTP/2 可以复用已有隧道，同一个目标也可能有其他任务。新连接收到字节可能只是 TLS 握手，不能据此判断命令成功或模型已经续接。本工具不解密目标 HTTPS，不自动重放模型请求，不强制换节点。

<details>
<summary>解读状态、等待时间和跨重启历史</summary>

- `data_observed` 表示上游有数据，`established_only` 表示只看到隧道建立，`eof_only` 表示只看到上游结束发送。`mixed` 表示建立或传输与错误都出现过，`errors_observed` 表示观察到错误且没有建立或传输记录。`no_recent_sample` 表示缺少近期样本，不能直接判定断网。
- `fault_to_attempt`、`fault_to_admission`、`fault_to_ready`、`fault_to_first_upstream_byte` 都从套接字异常开始计时，单位毫秒。它们分别记录新 CONNECT 到达、获得名额、隧道就绪、收到上游首批字节的时间。各阶段样本数可能不同，均值不能相加或直接相减。
- 普通 EOF、取消和本机截止时间不会启动关联窗口。每个工作进程最多暂存 256 个待匹配目标的随机哈希，重叠故障、排队期间改道和过期样本分开统计。只在 Clash 内换节点而端口和设置不变时，工具无法识别。
- `local_proxy_recovery` 记录本机补试。`upstream_io_faults` 和 `diagnostics.connection_closes` 可能记录同一条连接，不要相加。`settings_watch` 可检查设置通知及读取错误。
- `http_wait` 区分普通 HTTP 等待响应头、首段和后续正文。`tunnel_wait` 区分 HTTPS 隧道尚无上游字节和收到数据后的静默。空闲复用连接也会计时。

服务退出后仍可读取历史。默认约每 30 秒保存一次快照，每个安装目录最多保留约 16 MiB。诊断历史不记录请求正文、目标域名、令牌或代理凭据。公开反馈时请先遮盖本机路径等个人信息。

```powershell
.\AntigravitySystemProxy.exe --diagnostics-history | ConvertFrom-Json | ConvertTo-Json -Depth 16
```

</details>

## 常见问题

| 现象 | 处理方法 |
| --- | --- |
| 重启电脑后代理好像没生效 | 保存任务并完全退出已有进程，从带 `(System Proxy)` 的入口启动。搜索历史或更新器可能直接启动官方程序 |
| 安装提示 `redirected` | 直接从 Windows 文件资源管理器运行解压后的 `install.cmd`，避免宿主重定向开始菜单 |
| 找不到应用、快捷方式失效或端口冲突 | 先等官方更新完成，完全退出应用后重跑安装器。出现选择窗口时指定当前的 `Antigravity.exe` |
| 本机就绪但无法登录 | 检查代理节点、分流规则、网络和账号资格。`ready` 只说明本机转发器就绪 |
| 退出后仍有后台进程 | 等待 30 秒及现有连接结束。检查是否还有同一安装目录的应用进程 |
| 提示 `upgrade-pending` | 保留配置和备份，从完整解压目录重跑安装器恢复 |

## 升级

**升级本工具**　下载并完整解压新版。要让入口、监护和工作进程全部更新，请保存任务、完全退出 Antigravity，在**新版解压目录**打开 PowerShell，运行以下命令。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\install.ps1 -RestartEntry -DrainSeconds 60
```

维护更新期间新请求可能暂时失败。已有连接在期限内没有结束时，会取消本次维护更新并恢复接收。普通双击 `install.cmd` 在版本和配置兼容时可在线切换工作进程，旧连接由原进程继续服务。正在运行的入口和监护可能暂时保留旧版本。

**Antigravity 自身更新**　工具不关闭官方更新。启动器会等待被替换的程序文件恢复，并检查 Windows 登记的安装位置。旧路径已失效且只有一个有效候选时可自动迁移。旧程序仍存在时，还要求旧路径已取消登记、旧实例已退出且新版本明确更高。更新器直接重启时可能没有保留代理参数，建议更新完成后从代理入口重新打开。可用 `--application-check` 检查版本和候选位置。

**换电脑**　在新电脑上安装 Antigravity 和代理软件，再解压同一份 ZIP 运行安装器。无需复制旧电脑的配置、日志或快捷方式备份。

## 恢复原状

保存任务并完全退出 Antigravity，在**安装目录**打开 PowerShell。第一行预览恢复计划，确认无误后再执行第二行。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\restore-shortcuts.ps1 -InspectOnly
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\restore-shortcuts.ps1
```

恢复脚本停止转发器与监护，恢复已备份的快捷方式并移除新建的代理入口。它会保留 Antigravity、代理软件和工具的安装目录。恢复成功前请保留 `backup` 和 `shortcuts.json`。若原应用后来移动过，可能还需修复官方快捷方式。

## 可选设置

安装目录的 `config.json` 已包含本机应用路径和端口。只在顶层添加需要的字段，保留原有内容。修改前先备份，完全退出应用并等待转发器退出后再从代理入口启动。

| 字段 | 默认值 | 用途 |
| --- | --- | --- |
| `local_proxy_port_grace_seconds` | `0` | 设为 1–300 秒，让同一数字回环地址上的无认证 HTTP 代理换端口时，旧 CONNECT 和 WebSocket 有时间自然结束。仅在例外不变且新旧端口都可信时使用 |
| `disable_local_proxy_retry` | `false` | 设为 `true` 关闭本机代理 TCP 补试 |
| `disable_connect_diagnostics` | `false` | 设为 `true` 关闭 v5.35 的三组 CONNECT 统计。可用 `--status` 检查 `connect_diagnostics_enabled` |
| `reuse_running_native` | `false` | 设为 `true` 后，无参数启动时可尝试激活已经连接系统代理的原生窗口。复用成功时不会额外启动转发器，原生流量也没有本工具的诊断记录 |

宽限期内，新隧道走新端口，复用已有 HTTP/2 隧道的请求仍可能走旧端口。到期后仍在使用的旧隧道会关闭。开关系统代理、切换直连或更换凭据均不享受宽限。网络中断后能否恢复生成取决于应用及上游服务。

## 更多资料

[架构与升级流程](architecture-review.md) · [性能验证](performance-results.md) · [基准工具](benchmark/README.md) · [Go 源码与测试](native-source/) · [更新记录](CHANGELOG.md)

完整文档随 ZIP 提供。只使用预编译程序时无需编译源码。

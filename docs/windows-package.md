# Windows 包与 GitHub 构建

仓库：`https://github.com/goodperson888/ArbitrageDesk`

## 下载与使用

1. GitHub → Actions → Windows portable package → 最近成功的运行。
2. 下载 `ArbitrageDesk-windows-x64`，解压下载物和里面的程序压缩包。
3. 把整个 `ArbitrageDesk` 文件夹放到当前用户可写的目录，双击 `start-windows.cmd`。
4. 打开 `http://127.0.0.1:5001`，在设置中配置平台连接、代理及交易策略。
5. 停止所有服务：双击 `stop-windows.cmd`。停止服务不代表平仓。

包内带 Python 和依赖，不需要另装 Python。当前目标为 Windows 10/11 x64，使用浏览器界面；这是便携目录包，不是单文件 exe 安装程序。不要单独移动 python.exe，也不要放在公共共享目录中保存密钥。

首次运行从示例生成本机配置。实盘默认关闭；启动不自动开仓、不解除 STOP。换机可在设置中自行加密导出、导入配置与持仓；包含未平仓的导出要求先停止原电脑的实盘。新备份（格式 3）保存绝对时间，按新电脑时区转换持仓时间；旧备份没有来源时区，跨时区换机请在原电脑升级后重新导出。导入后重启并核对未平仓，已平仓历史直接保留。不要同时运行新旧目录。旧包升级前仍应另存自己的 `.env`、`config/config.yaml`、本机执行配置和 `data/`。

通用签名平台包含 Lighter、Lighter RH、Arcus、StandX；未平仓换机接管当前支持前三者。CI 离线验证页面模板、原生签名 DLL、文件锁、停止、加密迁移、账户核对与故障恢复；真实账户与成交仍需用户在 Windows 本机检查，步骤见 `docs/customer-acceptance.md`。Variational 的可选浏览器路径还需要本机 Chrome 和匹配的 ChromeDriver，包中不附带浏览器、钱包或驱动。

## 构建

在 GitHub 的 Actions 中选择 `Windows portable package`，点击 `Run workflow` 手动打包；推送代码或标签不会自动打包。构建机为 Windows x64，安装依赖、检查干净包后上传 ZIP 与 `.sha256` 校验文件，保留 14 天。失败不上传可用包；从对应步骤日志查看原因。

页面底部显示 `VERSION`。包内 `build-info.json` 包含版本、Git 提交、构建时间与源码逐文件摘要；归档前再次验证源码，防止检查后内容变化。校验下载可用 PowerShell `Get-FileHash .\ArbitrageDesk-windows-x64.zip -Algorithm SHA256`，结果应与旁边的校验文件一致。

`scripts/build_windows.py` 通过明确目录清单组装，排除运行目录；仅携带示例配置。Windows 首次启动由 `scripts/windows_launcher.py` 管理面板、API 及它们的子进程。现有 Mac 启停命令继续使用 `start.sh`。

Windows 密钥文件使用当前用户目录继承的 ACL，POSIX 系统继续使用 0600。不要把实际 `.env`、本机配置、数据库、诊断导出或浏览器会话提交到仓库。构建不需要交易密钥，也不应配置这类 Actions Secret。

## 长期运行容量

面板进程每 30 秒在独立后台线程检查普通运行日志，超过 10 MiB 滚动，保留 5 份。为兼容 Windows 已打开的输出句柄，保留最新一段后截短原文件；截短瞬间的普通文本输出可能丢失。订单意图、成交回执及防重记录不走此清理路径。

超过 14 天、且不关联任何持仓或执行编号的可选诊断，分批压缩到 `logs/diagnostic-archive` 后才从事件库删除，压缩归档保留 30 天。关联交易的证据一律保留；数据库繁忙立即跳过，不做在线 VACUUM。已有 SQLite 文件不会立即变小，释放页供后续复用；成交历史本身仍会增长，需要长期留存时另行备份。后台维护失败只写固定类型的告警，不影响交易工作进程。

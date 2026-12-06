# OKX Grid Bot · 欧易永续合约网格量化

一个给欧易（OKX）永续合约用的**中性网格交易程序**，带图形客户端、回测、三关参数优化、多因子研究、金融事件保护和美股永续合约支持。可以在自己电脑上运行，也可以部署到云服务器 7×24 小时运行。

![交易总览](docs/screenshots/overview.png)

> ⚠️ **风险提示**
> - 本项目仅供学习和研究，**不构成任何投资建议**。合约交易有杠杆，可能亏光本金。
> - 任何策略都不保证盈利，回测和模拟盘的结果不代表实盘表现。
> - 请先用模拟盘，充分理解程序的行为后再考虑实盘。使用本程序产生的任何损失由使用者自行承担。

---

## 功能

| 功能 | 说明 |
|---|---|
| 中性网格 | 价格跌了买、涨了卖，赚来回波动的差价；区间按波动幅度自动定，冲出区间自动重建 |
| 回测 | 5 分钟 K 线逐段撮合，保守成交规则 + 真实资金费，给出成交质量敏感度 |
| 参数优化 | 训练 / 验证 → 参数平原 → 滚动验证三道关，防止过拟合 |
| 影子账户 | 模拟盘运行时，用欧易正式盘逐笔成交另算一本账，估算实盘能赚多少 |
| 多因子研究 | 9 个免费因子 + 逻辑回归模型 + 战绩护栏（默认关闭） |
| 金融事件 | 自动采集 CPI、非农、FOMC 等官方发布，发布前后暂停加仓（默认只观察） |
| 美股永续 | 支持欧易的美股永续合约（如 NVDA），美股休市时段只减仓 |
| 多币种 | 最多 30 个币种，各自研究、各自参数，自动选币（只管模拟盘） |
| 风控 | 单币 / 组合止损、最大持仓、20 秒对账、订单意图先落盘、断点续跑、交易所故障自动重试 |
| 客户端 | Mac 原生窗口 / 浏览器控制台 / 带登录的网页端，中文界面 |

策略的完整逻辑见 **[docs/STRATEGY.md](docs/STRATEGY.md)**。

---

## 截图

| 实时监控台 | 币种管理与组合 |
|---|---|
| ![实时监控台](docs/screenshots/monitor.png) | ![币种管理](docs/screenshots/symbols.png) |
| **策略回测** | **参数优化（三道关）** |
| ![策略回测](docs/screenshots/backtest.png) | ![参数优化](docs/screenshots/optimize.png) |
| **方向看板** | **金融事件** |
| ![方向看板](docs/screenshots/direction.png) | ![金融事件](docs/screenshots/events.png) |
| **学习中心** | |
| ![学习中心](docs/screenshots/learn.png) | |

> 截图来自欧易**模拟盘**，盈亏数字已打码。

---

## 快速开始

### 1. 准备

- Python 3.9 或更高版本（[下载](https://www.python.org/downloads/)）
- 欧易账户。**先申请模拟盘 API**：在欧易网页或 App 切换到「模拟交易」，进入 API 管理，创建 API，权限只勾「读取」和「交易」。

### 2. 下载和安装

```bash
git clone https://github.com/appleboluo/okx-grid-bot.git
cd okx-grid-bot
./start.sh install        # Mac / Linux；Windows 双击 install.bat
```

第一次运行会自动从 `config.example.yaml` 生成 `config.yaml`。

### 3. 填写密钥

用文本编辑器打开 `config.yaml`，把模拟盘的三项密钥填到 `api → demo` 下面（也可以打开控制台后在「设置与密钥」页填写）。

> 🔒 `config.yaml` 已在 `.gitignore` 里，不会被提交。**千万不要把密钥发给任何人，实盘 API 绝对不要开「提现」权限。**

### 4. 运行

```bash
./start.sh console        # 浏览器控制台（推荐）；Windows 双击 console.bat
./start.sh app            # 生成 Mac 客户端「OKX网格量化.app」
./start.sh                # 命令行菜单：回测 / 参数优化 / 多因子分析 / 模拟盘 / 实盘 / 学习中心
./start.sh backtest       # 直接运行某一项：backtest | optimize | sentiment | demo | live | learn
```

建议的顺序：**回测 → 参数优化 → 模拟盘跑 2～4 周 → 看影子账户的估算 → 再决定要不要用小资金上实盘。**

更详细的操作说明见 [docs/USER_GUIDE.md](docs/USER_GUIDE.md)。

---

## 部署到云服务器（可选）

让程序在服务器上 7×24 小时运行，本机客户端通过 SSH 隧道连接。

1. 准备一台 Linux 服务器（作者用的是 Ubuntu 24.04、2 核 4 GB），用 SSH 密钥登录。
2. 复制 `client.example.json` 为 `client.json`，填上服务器 IP、用户名、SSH 密钥路径。
3. 在本机运行：

```bash
DRY_RUN=1 ./deploy.sh     # 只检查，不改任何东西
./deploy.sh               # 受控升级：维护停止 → 备份 → 切换代码 → 核对 → 恢复
```

4. 在客户端「设置与密钥」里填写 API（密钥只保存在服务器上，`deploy.sh` 不会覆盖它）。
5. 需要网页端时，在 `client.json` 的 `domain` 填域名，部署脚本会配置 Caddy 自动申请 HTTPS 证书；然后在服务器上运行 `.venv/bin/python admin.py` 设置登录密码。

服务端和交易进程是分开的：重启服务端不会停止交易，也不会让交易换上新代码。停止、升级、回滚的完整说明见 [docs/OPERATIONS.md](docs/OPERATIONS.md)。

建议：实盘 API 绑定服务器 IP；在云服务器的安全组里把 22 端口限制为只允许自己的 IP。

---

## 项目结构

| 文件 | 作用 |
|---|---|
| `main.py` | 命令行入口 |
| `engine.py` | 策略引擎（回测、影子账户、实盘共用） |
| `sim_core.py` | 模拟撮合 |
| `backtest.py` / `optimize.py` | 回测 / 三关参数优化 |
| `sentiment.py` / `learner.py` | 多因子采集和打分 / 机器学习方向模型 |
| `research.py` / `research_data.py` | 独立研究流程 |
| `live.py` | 模拟盘 / 实盘交易（订单、账本、对账、风控） |
| `shadow.py` | 影子账户 |
| `exchange.py` | 欧易接口（基于 ccxt） |
| `tradfi.py` | 美股永续：交易日历、休市规则、股票事件 |
| `events_*.py` / `event_guard.py` | 金融事件采集和保护 |
| `scalp*.py` | 超短周期模式 |
| `direction.py` | 方向看板 |
| `console.py` / `web/console.html` | 控制台后端 / 页面 |
| `server.py` / `webgate.py` / `app.py` | 服务器模式 / 网页登录网关 / Mac 客户端 |
| `deploy.sh` / `deploy/` | 部署和受控升级 |
| `tests/` | 离线测试（假交易所 + 合成数据，不联网、不用真实密钥） |

---

## 测试

```bash
tests/run_all.sh          # 在临时副本里运行全部测试，不碰你的 data/ logs/ 和密钥
```

改动 `engine.py`、`sim_core.py`、`backtest.py` 后，回归检查必须逐位一致：

```bash
python tests/fingerprint_check.py > /tmp/fp.json && cmp tests/fp_before.json /tmp/fp.json
```

---

## 数据来源

全部是免费公开数据：欧易公开接口（K 线、资金费、多空比、持仓量、爆仓、期权）、alternative.me（恐惧贪婪指数）、BLS / 美联储 / BEA / SEC / 白宫官网（金融事件）、NYSE 官方交易日历。不使用收费数据，不爬取社交媒体。

金融事件采集会访问美国政府网站，这些网站要求在请求头里写明联系方式：请设置环境变量 `OKX_EVENTS_UA`，例如 `okx-grid-bot/1.0 (contact: 你的邮箱)`。

---

## 开源协议

[GPL-3.0](LICENSE)。你可以自由使用、修改和分发；修改后再分发时，必须同样以 GPL-3.0 开源。

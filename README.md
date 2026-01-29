##### 关注我 **X (Twitter)**: [@yourQuantGuy](https://x.com/yourQuantGuy)

---

**English speakers**: Please read [README_EN.md](README_EN.md) for the English version of this documentation.

---


---

# 跨交易所套利机器人

本项目是一个加密货币期货跨所套利的框架，仅为分享交流目的，不能直接用于生产环境，实际交易需谨慎使用。

## 项目简介

本项目实现了一个跨交易所套利交易机器人，目前主要在 **edgeX** 和 **Lighter** 两个交易所之间进行价差套利。机器人通过在 edgeX 上挂 post-only 限价单（做市单），在 Lighter 上执行市价单来完成套利交易。

## 功能特性

- 🔄 **跨交易所套利**：自动检测并利用 edgeX 与 Lighter 之间的价差
- 📊 **实时订单簿管理**：通过 WebSocket 实时监控订单簿变化
- 📈 **动态均值阈值**：每秒采样价差，先收集 100 条再交易，触发条件为「瞬时价差 > 滚动均值 + 10」
- 📉 **仓位跟踪**：实时跟踪两边仓位，支持最大持仓限制
- 🛡️ **风险控制**：最大仓位限制、超时控制、**可用余额监控**（任一侧 < 10 U 则市价平仓后退出）
- 🛑 **优雅退出**：Ctrl+C 时市价平仓两边仓位，确认两边为 0 后再退出
- 📝 **数据记录**：记录交易与 BBO 数据到 CSV
- ⚡ **异步执行**：基于 asyncio 的异步架构

## 系统要求

- Python 3.8+
- edgeX 和 Lighter 交易所账户
- API 密钥和访问权限

## 安装步骤

### 1. 克隆仓库

```bash
git clone <repository-url>
cd cross-exchange-arbitrage
```

### 2. 创建虚拟环境

```bash
python -m venv venv
```

激活虚拟环境：

**macOS/Linux:**

```bash
source venv/bin/activate
```

**Windows:**

```bash
venv\Scripts\activate
```

### 3. 安装依赖

```bash
pip install -r requirements.txt
```

### 4. 配置环境变量

复制 `env_example.txt` 为 `.env` 并填写您的 API 凭证：

```bash
cp env_example.txt .env
```

编辑 `.env` 文件，填入你的 API 信息：

```env
# edgeX 账户凭证（必需）
EDGEX_ACCOUNT_ID=your_account_id_here
EDGEX_STARK_PRIVATE_KEY=your_stark_private_key_here

# EdgeX API 端点
EDGEX_BASE_URL=https://pro.edgex.exchange
EDGEX_WS_URL=wss://quote.edgex.exchange

# Lighter 配置（必需）
API_KEY_PRIVATE_KEY=your_api_key_private_key_here
LIGHTER_ACCOUNT_INDEX=your_account_index
LIGHTER_API_KEY_INDEX=your_api_key_index

# Telegram 通知（可选）
# 从 @BotFather 获取机器人 token
TELEGRAM_BOT_TOKEN=your_telegram_bot_token
# Telegram 群组 ID（群组 ID 可能为负数）
TELEGRAM_GROUP_ID=your_telegram_group_id
# 账户编号，用于在 Telegram 消息中标识账户
ACCOUNT_LABEL=A1
```

## 使用方法

### 基本用法
```bash
# TMUX的基础指令
tmux new -s edgeX1       # 新建会话
tmux ls                # 列出会话
tmux attach -t edgeX1     # 连接会话
tmux kill-session -t edgeX1   #杀死会话
```


```bash
python arbitrage.py --ticker BTC --size 0.002 --max-position 0.3 --long-threshold 10 --short-threshold 10
```

### 命令行参数

- `--exchange`：交易所名称（默认：edgex）
- `--ticker`：交易对符号（默认：BTC）
- `--size`：每笔订单的交易数量（必需）
- `--max-position`：最大持仓限制（必需）
- `--long-threshold`：保留兼容，实际触发使用动态均值+10（见下）
- `--short-threshold`：同上
- `--fill-timeout`：限价单成交超时时间（秒，默认：5）

### 策略逻辑（阈值与退出）

- **采样**：每秒记录一次 `Lighter买一 - edgeX卖一`（long）、`edgeX买一 - Lighter卖一`（short），并持续计算滚动平均值。
- **预热**：先收集 100 条数据再开始交易；之后持续用新数据更新均值。
- **触发**：当瞬时 `Lighter买一 - edgeX卖一` > 平均(long) + 10 时，edgeX 限价开多、Lighter 开空；当瞬时 `edgeX买一 - Lighter卖一` > 平均(short) + 10 时，edgeX 开空、Lighter 开多。
- **Ctrl+C 退出**：市价平仓两边仓位，循环检查直到两边仓位均为 0 后再退出。
- **可用余额不足**：若 edgeX 或 Lighter 任一侧可用余额 < 10 U，按正常退出流程市价平仓两边后再退出。

### Telegram 通知

配置 `TELEGRAM_BOT_TOKEN`、`TELEGRAM_GROUP_ID`、`ACCOUNT_LABEL` 后，机器人会向指定群组发送：

1. **程序启动**：套利程序已启动（含账号编号、时间）
2. **仓位不平衡**：两边仓位与净仓位，提醒检查仓位
3. **整点 / 半点**：EdgeX、Lighter 可用余额与仓位
4. **程序关闭**：关闭原因（人工干预 / 可用余额不足 / 仓位异常 / 异常退出）

### 使用示例

```bash
# 交易 ETH，每笔订单 0.01 ETH，设置 5 秒超时
python arbitrage.py --ticker ETH --size 0.01 --long-threshold 10 --short-threshold 10 --max-position 0.1 --fill-timeout 5

# 交易 BTC，限制最大持仓为 0.1 BTC
python arbitrage.py --ticker BTC --size 0.002 --long-threshold 1 --short-threshold 20 --max-position 0.1
```

## 项目结构

```
cross-exchange-arbitrage/
├── arbitrage.py              # 主程序入口
├── exchanges/                # 交易所接口实现
│   ├── base.py              # 基础交易所接口
│   ├── edgex.py             # edgeX 交易所实现
│   ├── lighter.py           # Lighter 交易所实现
│   └── lighter_custom_websocket.py  # Lighter WebSocket 管理
├── strategy/                 # 交易策略模块
│   ├── edgex_arb.py         # 主要套利策略
│   ├── order_book_manager.py    # 订单簿管理
│   ├── order_manager.py     # 订单管理
│   ├── position_tracker.py  # 仓位跟踪
│   ├── websocket_manager.py # WebSocket 管理
│   └── data_logger.py       # 数据记录
├── requirements.txt         # Python 依赖
├── env_example.txt          # 环境变量示例
└── README.md               # 项目说明文档
```

## 工作原理

1. **订单簿监控**：通过 WebSocket 实时接收 edgeX、Lighter 的订单簿更新
2. **价差采样**：每秒记录 `Lighter买一 - edgeX卖一`（做多阈值）、`edgeX买一 - Lighter卖一`（做空阈值），并计算滚动均值
3. **预热与触发**：先收集 100 条数据再允许交易；当瞬时价差 > 对应均值 + 10 时触发套利
4. **订单执行**：
   - 做多：edgeX 限价开多，Lighter 开空
   - 做空：edgeX 限价开空，Lighter 开多
5. **仓位与余额**：实时跟踪两边仓位；每 10 秒检查可用余额，任一侧 < 10 U 则市价平仓后退出
6. **退出平仓**：Ctrl+C 或低余额退出时，循环市价平仓两边直至仓位为 0，再关闭连接

## 注意事项

⚠️ **风险提示**：

- 套利交易存在市场风险，请确保充分理解交易机制
- 建议先在测试环境或小额资金下测试
- 注意网络延迟和交易所 API 限制
- 定期检查仓位和资金状况
- 程序启动后会先采集约 100 秒价差数据再开始交易；可用余额 < 10 U 将自动平仓退出

## 依赖说明

主要依赖包括：

- `python-dotenv`：环境变量管理
- `asyncio`：异步编程支持
- `requests`：HTTP 请求
- `tenacity`：重试机制
- `edgex-python-sdk`：edgeX 官方 Python SDK（fork 版本，支持 post-only 限价单）
- `lighter-python`：Lighter 交易所 SDK

## 许可证

请查看 [LICENSE](LICENSE) 文件了解详情。

## 贡献

欢迎提交 Issue 和 Pull Request！

## 联系方式

如有问题或建议，请通过 Issue 联系。

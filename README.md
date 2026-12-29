# CryptoTradingSystem

一个面向加密资产研究与模拟交易的 Python 系统。包含行情采集、交易所适配、因子分析、策略回测、订单管理、风险控制和本地 Web 工作台。默认使用纸盘模式。

## 本地启动

建议使用 Python 3.11 及独立虚拟环境。在项目根目录运行以下命令。

~~~sh
python -m pip install -r requirements.txt
python scripts/verify_env.py
python -m uvicorn web.main:app --host 127.0.0.1 --port 8000
~~~

浏览器访问 http://127.0.0.1:8000 。部分行情、新闻和 AI 功能依赖外部服务。没有模型权重时，机器学习信号会自动降级。可参考 config/settings.py 设置环境变量，受保护的 API 需要设置 OPS_TOKEN，请用随机生成的本地令牌通过 X-Ops-Token 请求头访问。个人配置仅保存在本地。请勿把密钥、账户数据或运行目录提交到 Git。

## 横截面反转纸盘示例

Web 工作台默认显示该示例。另开终端，在项目根目录运行以下命令。只读取 Binance 公开合约行情，无需交易密钥，不会下单。

~~~sh
python -m core.research.xs_reversal_tracker --watch
~~~

去掉 --watch 可只更新一次。持续模式每五分钟检查一次。首次运行按过去 24 小时成交额选取最多 50 个交易中的 USDT 永续合约，之后固定币池。状态保存在本机 data/examples/xs_reversal.json，仓库不包含历史记录。

每日 UTC 零点以刚收盘的 1 小时 K 线计算 EMA(21) / 收盘价 − 1。每个合约最多读取 200 根，至少需要 50 根连续数据和 30 个有效合约。最高十分位做多，最低十分位做空，两边各占一半，组内等权。按收盘价模拟持有 24 小时，扣除资金费净支出和 0.15% 双边合计成本。收盘价是模拟假设，实际成交可能不同。

次日零点后五分钟开始结算。超过零点 30 分钟才生成的组合标为补录。日均净收益只统计按时生成且已结算的组合。缺少退出价格或资金费记录时暂缓结算，超过三天宽限期记为数据不足。没有运行程序的日期不自动回补。

## 自定义研究

- strategies/ 下提供技术指标、统计套利和量化策略示例。通用策略与跟踪器独立。
- core/research/tracker_registry.py 提供只读状态注册接口。内置一个横截面反转示例。要在本地展示状态，可在应用初始化时注册返回字典的同步函数。
- core/live_mirror/ 保留交易场所工具和禁用状态的接口。此版本不提供自动跟单、个人账本或实盘跟踪策略。常规交易模块仍具备下单能力，请保持模拟模式并在隔离环境中测试。

~~~python
from core.research.tracker_registry import register
register("demo", lambda: {"name": "Demo", "status": "idle"})
~~~

## 验证

~~~sh
python -m pytest tests -q
~~~

测试覆盖回测成本、仓位方向、保护性退出、订单安全和公开版默认行为。测试结果不代表交易表现。

## License

[MIT](LICENSE) 。第三方前端组件保留各自的许可文件。

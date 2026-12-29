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

## 自定义研究

- strategies/ 下提供技术指标、统计套利和量化策略示例。通用策略与跟踪器独立。
- core/research/tracker_registry.py 提供只读状态注册接口。默认列表为空。要在本地展示状态，可在应用初始化时注册返回字典的同步函数。
- core/live_mirror/ 保留交易场所工具和禁用状态的接口。此版本不提供自动跟单、个人账本、跟踪策略或预设交易参数。常规交易模块仍具备下单能力，请保持模拟模式并在隔离环境中测试。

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

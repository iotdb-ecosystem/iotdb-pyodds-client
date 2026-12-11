# Python REST 客户端与批处理适配器

一个无运行时第三方依赖的 Python 客户端和面向模型工作流的批处理适配器。

## 功能

- 树模型 REST v1/v2 SQL 调用和 tablet 写入。
- 表模型 REST v1 查询、建表、分页和 tablet 写入。
- Basic 认证、请求超时、TLS 校验、响应大小限制和结构化错误。
- 映射树模型列式响应与表模型行式响应，并转换数值和布尔类型。
- 提供最小化的 `IoTDBBatchStore` 读、分页、批量写入接口。
- 支持注入 HTTP transport，以便可重复测试。

## 环境要求

- Python 3.10+
- 测试需要 `pytest`

## 安装与测试

```sh
python -m pip install -e ".[test]"
python -m pytest
```

运行时仅使用 Python 标准库。

## 示例

```python
from iotdb_pyodds import Batch, IoTDBBatchStore, IoTDBRestClient, Model

client = IoTDBRestClient(
    "http://localhost:18080",
    "root",
    "root",
    model=Model.TABLE,
    database="telemetry",
)
store = IoTDBBatchStore(client)

page = store.read_page("SELECT time, temperature FROM readings", limit=100, offset=0)
store.write(Batch(
    target="readings",
    timestamps=[1700000000000],
    columns=["temperature"],
    data_types=["FLOAT"],
    values=[[21.5]],
    categories=["FIELD"],
), database="telemetry")
```

树模型写入使用 root 限定的设备路径。表模型写入需要数据库、简单表名和列名，并为每列提供 `TAG`、`ATTRIBUTE` 或 `FIELD` 分类。本仓库提供可复用的客户端与适配器，不修改或集成到其他机器学习项目中。

## 上游来源

本项目是 [`Shawshank-Smile/PYTSDA-TDengine`](https://github.com/Shawshank-Smile/PYTSDA-TDengine) 的 Apache IoTDB 对应实现，该上游是面向 TDengine 的 IoT 平台集成。上游采用 MIT 协议，本项目改编自上游的部分沿用该协议，署名见 [NOTICE](NOTICE)。

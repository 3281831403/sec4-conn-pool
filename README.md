连接归还到池子时没有清理会话上下文，下一个租户拿到的连接还带着上一个人的身份：任何连接都不得跨租户复用，归还后的连接不得携带前一次身份，借出必须留下记录，空闲连接必须按策略回收，批量处理时每个租户各自独立。

## 契约

- 连接按租户与身份隔离。
- 归还时必须清理会话上下文。
- 复用时必须校验租户。
- 空闲连接必须回收。
- 借出必须写入借出记录。
- 批量处理中每个租户独立。

## 不变量

- 任何连接都不会跨租户复用。
- 归还后的连接不携带前一次身份。

## 数据结构

store 是字典，conns 为连接列表，borrows 为借出记录列表，seq 为连接序号。

连接字段：conn_id、tenant、identity、context、in_use、created_at、last_used、borrowed_at。

context 字段：tenant、principal、role、search_path、guc。

借出记录字段：conn_id、tenant、identity、at。

策略字段：isolate、reclaim、max_conns、idle_ttl 以秒计、clear_context。

批量返回：以 request_id 为键，值包含 request_id、tenant、conn_id。

## 运行测试

python -m pytest tests -q

## 字段表

| 字段 | 取值 |
| --- | --- |
| 所属领域 | 安全 |
| 子方向 | 漏洞检测与攻防 |
| 任务类型 | Bugfix |
| 语言/框架 | Python 3, pytest |
| 环境可复现等级 | 无外部依赖 |


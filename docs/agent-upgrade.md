# 个人助手升级与验收

本次升级复用 Assistant 的流式问答、内部 gRPC、授权和存储。服务端默认启用只读工具并发、细分进度、滚动摘要、历史查找、跨会话检索和按依据重排。

## 请求如何执行

- `AskAssistant` 和 `AskAssistantStream` 共用[工具循环](../internal/services/assistant/tools.go)。模型根据实际公布的函数选择参数。服务端校验整批调用，执行工具，将带原调用编号的结果按顺序交回模型。每轮都受同一超时、授权和序列化字节预算约束。相同会话依靠现有租约串行提交。
- `current_time` 在本地读取当前时区。同一轮多个 `check_availability` 复用 `Calendar.CheckAvailability`，仅在本问允许读取日历时开放。每轮最多 4 个调用，整问最多 8 个。相同毫秒时间窗合并一次，独立时段每问最多并行 2 次。全进程最多并发 `max(2, QS_AI_CONCURRENCY)` 次日历读取。任一读取失败会取消同批其他读取并等待读取结束，禁止把部分结果交给模型。
- `prepare_schedule` 必须独占一轮，只生成待确认草案。实际写入仍经 `ConfirmAssistantAction`。混合草案、越界参数、未公布的工具或重复调用编号都会在发出日历 RPC 前被拒绝。
- `QS_AI_CONCURRENCY` 默认每实例 16 个推理槽。耗尽时返回 `AI_BUSY`。配置中心只合并 500 微秒窗口内尚未发出的版本检查。请求发出后，新检查重新读取。用户身份、会话有效性、来源复核、完整配置与密钥均独立处理。
- 群问答继续按群 AI 授权、成员身份和消息可见性取证。个人工具只访问本人的助手会话，无法检索私聊、群消息或其他账号。个人和群仍各有一个 AI 授权开关。

## 服务端默认设置

ConfigCenter 在新配置和旧快照缺少对应字段时，都会启用以下四项能力。管理端通过 `GET /admin/v1/ai` 读取生效值。`PUT /admin/v1/ai` 按版本替换整份配置，省略项恢复默认。若要保留明确关闭的能力，请在读到的完整 `settings` 上修改。可选布尔字段保留显式的 `false`，不会在重启或跨服务传输后恢复为开启。

| 配置 | 默认值 | 生效条件 |
| --- | --- | --- |
| `rolling_summary` | `true` | `recent_turns > 0`，在同线程近期窗口之前整理原话 |
| `history_search` | `true` | `tool_rounds > 0`，本人明确要求查找助手历史 |
| `history_cross_thread` | `true` | 历史查找可用，且本人明确指定其他助手会话 |
| `history_planning` | `true` | 历史查找可用，且本人明确要求重排 |

模型仍需有效的供应商配置、密钥和推理授权。新上下文功能还要求 `memory_limit > 0`，个人 AI 授权已开启且适用第 2 版用途说明。原有的零预算继续生效。

- 个人授权与群授权独立，初始状态保持关闭。新开个人授权时，`SetPersonalAI` 沿用现有操作号和版本检查，省略说明版时采用当前 `GetPersonalAI.usage_notice` 所对应的版本。明确指定第 1 版仍限于原有用途。
- 旧授权不会随部署、读取设置或原开关的重复提交自动升级。明确接受第 2 版说明可保留原有授权版本和有效偏好。撤回后重新授权会创建新代次。操作重放始终只读当前状态。
- 授权、用途版本及功能生效后才会为合格的新问答建立来源。旧对话可回看，不回填。拒用、隐私控制、重答、偏好学习、日历、工具、个性化回答和查证产生的问答均不能充当新来源。助手回答还要通过背景来源检查。

滚动发布时，先让所有网关接受新进度码，再更新 ConfigCenter 和 Assistant。助手库通过启动迁移创建 `assistant_turn_context` 与索引。需保证同一账号的写入、清空和重放均由支持附表的副本处理。混合版本期间可在管理端显式暂停新上下文功能。

## 服务端进度事件

`AskAssistantStream` 默认通过原有 `event=progress` 和 `payload.stage` 发送状态。请求无需新字段。进度与正文使用相同的请求编号、递增序号、授权检查和背压处理。进度不落库，也不会进入模型输入。重放、直接澄清和隐私控制可直接返回终帧。

| 阶段 | 触发时机 |
| --- | --- |
| `thinking` | 已预约个人问答，准备上下文，或工具结果返回后开始下一轮推理 |
| `searching` | 历史查询参数校验通过，或群问答开始取证 |
| `verifying` | 使用已找到的历史片段或群消息核验依据 |
| `checking_calendar` | 整批日历查询通过校验，同一批并行读取只发一次 |
| `preparing_schedule` | 准备日程草案，尚未写入日历 |
| `tool` | 执行本地时间等其他只读工具 |
| `writing` | 本轮首次发送可见正文之前。工具导致 `reset` 后，新一轮可再次进入此状态 |

普通问答的典型顺序为 `thinking → writing → delta → OK`。日历查询可出现 `thinking → checking_calendar → thinking → writing → delta → OK`。查证命中时通常为 `thinking → searching → verifying → OK`，中间没有正文。群问答沿用 `searching` 和 `verifying`。参数不完整、未授权或混入非法工具时，服务端不会发出对应的工具执行状态。

## 上下文与历史查找

普通问答保留近期完整问答和相关长期偏好。新线程不自动拼入其他线程的原文。开启摘要时，服务端在 `history_hours` 内从近期窗口之前最多 32 轮合格用户问题中选取原句，最多 6 条、1,536 字节。相互冲突的同字段原句成组保留，明确更正优先。摘要随请求重算，无额外模型调用。实际发送的请求按完整 JSON 计量，超出 `context_bytes` 时只裁剪完整单元。

查证请求的第一轮模型输入仅含查证规则、当前问题和单个 `search_history` 工具。服务端从当前用户明确表达中固定账号、会话范围、时区与近 30 个自然日内的日期窗口。范围不清时先澄清。拒用历史、代问、混合写入、隐私冲突等情况不开工具。工具参数只允许以下字段。

| 参数 | 服务端约束 |
| --- | --- |
| `query` | 必填，主题中的连续原词，2–32 码点。至少两个字母或数字，拒绝空泛词或敏感材料 |
| `from`、`to` | 同时省略或同时给出，`YYYY-MM-DD`，首尾日期均含，不能扩大范围 |
| `order` | `relevance`、`newest` 或 `oldest`，默认 `relevance` |
| `limit` | 1–5 的整数，默认 3 |

每轮一次，整问最多两次，且不超过 `tool_rounds`。后一次允许根据第一次结果改词、调整日期或排序，单改条数不能重复查。每账号每分钟额外限制 6 个查证请求。两次共用 128 条候选、512 KiB 原文、500 毫秒取数和筛选预算。每次工具结果最多 3,072 字节，整问最多 8 条片段。检索按字面匹配，可能漏掉同义表达和窗口之外的记录。结果被裁剪时提示只检查了部分记录。

每次查找在一个数据库连接上完成取数、筛选和来源复核。等待连接的时间计入上述 500 毫秒。两次授权检查之间不保持事务，复核时能读到已提交的撤回。提交给模型或向网关发送下一帧之前释放连接。

### 用两个会话验收

1. 在开启查找、跨会话和重排的测试环境中，用已确认 v2 的账号在会话甲说“杭州第二天定在植物园，雨天改去博物馆。”在新会话乙只问“第二天去哪”，应无甲的原文。
2. 在乙问“帮我找回其他助手会话里的杭州行程。第二天会下雨，按雨天重排一下，下午别排太满。”模型可先查 `{"query":"杭州行程"}`，再缩短为 `{"query":"杭州","order":"newest"}`。返回片段带本问临时编号、发言角色、日期和原句。查证模式只下发进度和最终答复，内部工具不出现在 `AssistantTurn.tools`、`tools_used` 或重放中。
3. 若 `H1` 是上述本人原话，模型可返回 `{"use":["H1"]}`。开放重排且用户明确要求时，也可返回下方结构。服务端只接受已给编号和原句中唯一出现的地点。助手旧建议仅可作备选。否定、撤销等风险会使建议退回原文澄清。输出不代表已查询天气、营业情况、预约状态或创建日程。

```json
{
  "basis":["H1"],
  "slots":[
    {"period":"morning","choice":"visit","ref":"H1","place":"博物馆"},
    {"period":"afternoon","choice":"free"}
  ]
}
```

4. 在另一设备回看乙或按同一操作号重放，应得到相同结果。关闭授权后仍可回看已完成的历史。清空甲后重新读取乙，应显示“相关历史已不可用。”即使只清空曾送给模型但未被最终引用的来源，整条派生结果也会失效。进行中的请求检测到来源丢失时返回 `AI_CONTEXT_STALE`。

附表只存来源边界、摘要值、角色与原文区间等元数据，不复制原话、模型输出或工具参数。查证结果以 `memory_revision=0` 隔离，主表只保存安全占位或无依赖的固定答复。回看按原文恢复，来源损坏或删除时保留占位，不依赖模型。清空不能撤回已送给模型服务商或屏幕上已显示的内容。

## 回归、观测与回滚

```bash
make proto-check SERVICE=assistant
make proto-check SERVICE=config-center
go vet -tags='drill load observe' ./...
go test -count=1 ./...
go test -race -count=1 ./...
QS_AI_CONCURRENCY=16 go test -count=1 -tags=load -v -run '^TestAssistantAgentConcurrentReads$' ./tests
QS_AI_CONCURRENCY=64 go test -count=1 -tags=load -v -run '^TestAssistantAgentConcurrentReads$' ./tests
```

最后两项使用本地临时库、独立账号、WebSocket、真实回环 RPC 和模拟 SSE 模型。请在未设置 `QS_TEST_HTTP` 的环境运行。所有请求到达后才放行，日历波次每账号 3 次逻辑查询应产生 2 次读取，历史波次必须返回本账号的唯一原句。

先按每实例默认 16 槽验证，再单独将 `QS_AI_CONCURRENCY` 提至 64 做压力测试。本地 SQLite 的每个库只有一个连接。如果在 `searching` 后收到 `DEADLINE_EXCEEDED`，请核对 `ai_history_search` 耗时、数据库连接等待和机器负载。生产容量还受模型限额、实际响应时间、认证服务和副本数约束。

- 观察 `ai_tool_read_wait`、`ai_tool_read_coalesced`、`model_version_coalesced`、`ai_inflight` 和 `AI_BUSY`。查证另看 `ai_history_allowed`、`tool_search_history`、`ai_history_candidates`、`ai_history_matches`、`ai_history_fitted`、`ai_history_cited`、`ai_history_partial`、`ai_history_turn`。计数单位分别包含请求、调用、候选轮次及片段，不能直接相除当作正确率。用带标注的合成问句分开检查触发、候选覆盖、发送片段和最终引用。
- 若发生越权、撤回失效或错误引用，先关闭受影响的配置。按依赖逆序关闭 `history_planning`、`history_cross_thread`、`history_search`、`rolling_summary`，保持 `settings.enabled` 与供应商设置不变。保留支持引用校验和清空的读取版本以及附表。不要通过删表回滚。旧二进制只能看到派生结果的占位，且无法清理新附表。
- 若 Calendar 承压，可下调实例的 `QS_AI_CONCURRENCY` 并滚动重启。需要立即暂停工具时，将 `tool_rounds` 设为 0。这也会暂停时间查询、日程草案和历史查找，普通问答仍能运行。

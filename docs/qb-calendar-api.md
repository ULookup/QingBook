# QB04、QB05、QB06、QB15、QB20 服务端接口

本页记录已实现的网关命令和联调边界。[P1 方案](business-p1.md)与 [P2 方案](business-p2.md)另列产品建议和验收场景。完整字段见 [活动](../internal/services/calendar/proto/activity.proto)、[详情](../internal/services/calendar/proto/schedule.proto)、[协作](../internal/services/calendar/proto/collaboration.proto)、[重复安排](../internal/services/calendar/proto/weekly.proto)和[助手选段](../internal/services/assistant/proto/planning.proto)。

## 调用约定

- 所有表内命令要求登录。除个人系列和私人草稿读取外，群操作传目标 `conversation_id` 和本人当前 `membership_epoch`。下表称这两个字段为「群身份」。退群重入必须重新取值，旧代次返回 `EPOCH_STALE`。原组织者退群后，群主需完成现有活动接管流程才有组织者权限。
- 活动详情请求传群身份和 `activity_id`。编号来自 `Schedule.schedule_id`。修改已有活动及其报名、候补、签到、反馈、筹备时，另传详情的 `version` 作为 `expected_version`。排队、个人报告、单项任务各有独立版本。收到 `VERSION_CONFLICT` 时重新读取对象，向用户展示变化后再提交。
- 所有新增写命令和预览都传 `operation_id`。一次意图跨端重试使用同一编号及原内容。复用成功编号改写内容会收到 `IDEMPOTENCY_CONFLICT`。成功回执只记必要的结果引用，重放重新鉴权并返回当前可见状态。时间为 Unix 毫秒，时区为 IANA 名称。到期边界按服务端时间判断。
- `activity.changed`、`calendar.changed`、`notification.changed` 用于提示客户端刷新。推送延迟、断线重连或旧通知打开时，以当前详情为准。不得把活动列表里的零值当成完整的报名或队列数据。

## QB04 名额与候补

| 命令 | 参数与返回 |
| --- | --- |
| `CreateActivity` | 群身份、`appointment`。默认不限额。限额时传 `capacity` 1 至 2000 和 `signup_deadline`，截止须晚于当前时刻且不晚于开始。创建者须另行报名 |
| `UpdateActivity` | 活动详情参数及完整 `appointment`。可在原截止前修改 `signup_deadline`，省略或传零保留原设置。容量和签到反馈开关创建后固定。`CancelActivity` 不附带策略参数 |
| `GetActivity` | 返回 `joined_count, capacity, signup_deadline, reserved_count, round, enable_feedback`。`my_queue` 为空、`waiting` 或 `offered`。在队时有 `queue_version, ahead`，被邀请时附 `offer_id, expires_at`。`waiting_count` 仅组织者可见，队列无公开名单 |
| `JoinActivity` 和 `ConfirmPlan` | 同一名额检查。满员、有优先排队者占满空位或本人已排队时返回 `CAPACITY_FULL`，客户端可提示手动候补 |
| `SetWaitlist` | 活动详情参数和 `enabled`，返回最新 `Schedule`。加入传 `true`、`queue_version=0`。退出或放弃预留传 `false` 和当前 `queue_version`，旧请求不能撤掉新票 |
| `DecideSeatOffer` | 活动详情参数及 `offer_id, round, accept`。接受时可带 `preferences, allow_conflicts`，返回 `ScheduleResult`。遇到 `needs_confirmation=true` 先展示冲突，确认后带 `allow_conflicts=true` 再提交，预留时钟继续走。拒绝不传偏好和冲突许可 |

单场活动加锁后按队号递补。活动开始、结束时间或地点变更时 `round` 从初值 1 递增，未过期邀请按原序重新发放。仅改文案不换轮。已报名者继续占席，时间更改不会代替用户退出。旧活动和助手发起的普通活动按不限额处理。当前实现覆盖有效报名人数和变更轮次，未新增 QB03 逐人改期回执或催办功能。

每次邀请最长 30 分钟，最晚到报名截止。`RunReminders` 扫描过期票，成员变更投影和名额写入也会清理失效代次。`ListNotifications` 的 `kind=seat_offer` 有效时返回 `conversation_id, membership_epoch, schedule_id, offer_id, expires_at`，其中 `schedule_id` 是活动编号。点击后先 `GetActivity`，按最新活动版本和本人邀请操作。已处理、失权或过期的通知返回 `unavailable=true` 并隐藏目标。通知丢失仍可从活动详情操作。当前未实现独立空位转化率报表。

## QB05 群活动与复制

| 命令 | 参数与返回 |
| --- | --- |
| `ListGroupActivities` | 群身份、可选 `filter`。`all`、`organized`、`joined`、`available` 分别表示全部、本人组织、本人报名、本人未报名。最后一项不承诺尚有空位。按开始时间正序列未结束场次，发布中和失败状态仅发起人可见 |
| `ListManagedHistory` | 群身份，不传筛选。只列同群已结束、成功发布、仍由本人当前身份管理的场次，按结束时间倒序 |
| `GetActivityTemplate` | 活动详情参数。返回 `source_id, source_version, title, location, description, duration_ms`。检查发言权及组织者身份 |
| `CopyActivity` | 群身份、`source_id, source_version` 与未来开始的完整 `appointment`。可新设 `capacity, signup_deadline, enable_feedback`。返回独立活动和发卡状态 |

列表传 `cursor, limit`，默认 50，最多 100 条，`next` 只能用于同一账号、群身份、列表及筛选。复制重新核验来源和发言权，无报名、提醒、偏好、投票、候补、筹备或相册继承。发卡沿用 `publishing → active / failed`。状态未定时持原操作编号重查，恢复任务 `RecoverCards` 继续尝试。明确失败后需修正再用新编号发起。

## QB06 自愿签到与反馈

创建活动时传 `enable_feedback=true` 同时启用签到和反馈，默认关闭。接口只需要登录身份和活动信息，无定位或设备信息。

| 命令 | 参数与返回 |
| --- | --- |
| `GetActivityParticipationSummary` | 活动详情参数。返回 `version, round, phase, eligible, checked, answer, report_version, organizer, suppressed` 等。`phase` 按时间为 `upcoming / checkin / feedback / closed` |
| `SetActivityCheckin` | 活动详情参数及 `round, report_version, enabled`。仅在 `[start_time, end_time)` 允许已报名者自报或撤销 |
| `SetActivityFeedback` | 活动详情参数及 `round, report_version, answer`。结束后 48 小时内可传 `yes / unsure / no / clear`，最后一项撤回答案。无需曾签到 |

两种写入共享同一份个人报告版本，首次为 0。更改时间或地点清空旧轮结果。正常结束后移出个人日历仍保留结束时的反馈资格，退群重入不会继承。组织者可看 `self_checkins`，普通成员只能看本人状态。反馈窗口内隐藏分布。窗口关闭后组织者首次读取时剔除失权身份，冻结汇总并删除个人报告，有效反馈少于 5 份时 `suppressed=true` 且无分布，达到阈值才返回 `feedback` 各选项计数。已冻结汇总不随以后离群改变。未触发首次汇总的明细当前没有额外定时清理周期。活动取消后不可继续查询或填写。

## QB15 活动筹备和可选 AI 草案

| 命令 | 参数与返回 |
| --- | --- |
| `ListActivityTasks` | 活动详情参数。返回 `version, frozen, organizer, items`。每项有 `task_id, version, fields, state, claimant_id`。修改该项时将其 `version` 作为 `task_version`。按清单顺序一次返回，客户端可按状态筛选 |
| `PublishActivityTasks` | 活动详情参数、`items` 和可选 `preview_id`。组织者每批发布 1 至 50 项，单场含撤项累计最多 100 项。每项 `title` 1 至 120 字，可选 `description` 最多 500 字 |
| `EditActivityTask` | 活动详情参数及 `task_id, task_version, fields`，组织者只能编辑空缺项 |
| `ChangeTaskState` | 活动详情参数及 `task_id, task_version, action`。`claim` 自愿认领，`release` 由本人或组织者释放，`complete` 仅认领者本人完成，`remove` 仅组织者撤项。写入均返回最新清单 |
| `PreviewActivityTasks` | Assistant 命令。群身份、`activity_id, expected_version, message_ids`。仅组织者可选同群当前可见的 1 至 20 条文字，返回私人 `PlanPreview`，`kind=tasks`，`task_candidates` 最多 20 项 |
| `GetPlan / CancelPlan` | 用预览的 `operation_id` 读取或撤销，撤销附预览 `version` 作为 `expected_version`。`ConfirmPlan` 不能发布筹备事项 |

任务 `open → claimed → done`，释放回到 `open`，撤项后隐藏。具发言权的成员均可认领，认领不产生报名，禁言后仍可释放。退出活动或离群释放未完成项，离群者已完成项隐藏账号。关键改期保留原认领，开始后冻结操作，取消后关闭清单。

AI 走现有配置中心、模型并发和账号额度，模型及群 AI 默认关闭，手写独立可用。仅选中文字发给模型，不附聊天上下文、消息元数据、正式卡内容、个人历史或待回应。输出须有有效来源序号，标题和说明须能在对应文字中逐字找到。预览由内部 `Calendar.StageActivityTasks` 保存 10 分钟。客户端勾选及编辑后，另用新的发布操作编号，将预览 `operation_id` 填入 `preview_id`，显式提交选中内容，条目数不得超过候选数。发布前复查原登录会话、当前组织者身份、群 AI 版本和消息可见性。关群 AI 后再打开也不能恢复旧草稿。成功发布后同事务销毁私人草稿并写回执，已公开事项不附原文链接。服务端无法识别用户手动重新输入的相同文字，公开前仍需人工复核。

## QB20 每周个人安排

| 命令 | 参数与返回 |
| --- | --- |
| `PreviewWeeklySeries` | 新建传未来的 `appointment`、可选 `preferences`、`count` 或 `until` 二选一。`count` 为 1 至 52，`until` 为原时区含当天的 `YYYY-MM-DD`，结果仍限 52 场。返回 `preview_id, expires_at, series_id, version, changed_ids, occurrences, local_times, needs_confirmation` |
| `PreviewWeeklySeries` 修改或取消 | 传 `series_id, occurrence_id, expected_version, scope, action`。`occurrence_id` 是所选场次的 `schedule_id`。`scope=single / future` 选择本次或本次及以后。`action=edit` 另传完整 `appointment`，省略偏好保留原偏好。`action=cancel` 不传时间和偏好 |
| `CommitWeeklySeries` | 提交独立的 `operation_id, preview_id, expected_version`，新建版本为 0，编辑取系列版本。冲突已审阅后传 `allow_conflicts=true`。返回完整系列和 `changed_ids` |
| `GetWeeklySeries` | 传 `series_id`，仅本人可读。`occurrences` 按原 `ordinal` 排列，含已取消例外及 `single_override`。`local_times` 同序提供带 UTC 偏移的当地起止时间 |

预览 10 分钟内有效，逐场返回 `conflict_ids`。每场至多处理 100 条外部冲突，超出需缩小范围。确认时按系列版本和冲突引用重新核验，冲突变化返回 `VERSION_CONFLICT`，过期返回 `PLAN_EXPIRED`。未确认的预览不写正式日程。所有场次和提醒在同一事务中落盘，单次修改保留原编号。按原当地时间逐周计算，跳时按缺口顺延，重叠时间取较早时刻，首场沿用明确传入的绝对时刻。实际时长不变。

以场次序号确定后续范围，保留已开始场次。未来段编辑保留后续单次例外，未来段取消包含未开始的改期例外。`GetSchedule / ListSchedules` 返回系列编号及序号。旧 `UpdateSchedule / DeleteSchedule` 以及缺少范围的 `ConfirmPlan` 改期返回 `VERSION_CONFLICT`。当前只支持有限个人系列，直接物化所有实例，未实现群系列、无限循环或时区数据库升级后的自动重排。

## 验证

[集成测试](../tests/qb_calendar_test.go)覆盖名额并发与邀请、旧端草稿确认、复制、反馈阈值、认领和重复安排。[可选 AI 集成测试](../tests/qb_calendar_ai_test.go)使用本地模拟供应商，覆盖开关、选段、撤回、隐私和跨端提交。[时区单测](../internal/services/calendar/weekly_test.go)覆盖纽约春秋切换和缺失、重复时刻。

```sh
make proto-check SERVICE=calendar
make proto-check SERVICE=assistant
make proto-check SERVICE=space
go test -p 2 ./internal/services/calendar/... ./internal/services/assistant/...
go test -p 2 ./tests -run '^Test(Calendar|Planning|QB04|QB05|QB06|QB15|QB20)' -count=1
```

以上走本地测试栈。生产 MySQL 并发、真实模型、跨服务网络故障和移动端界面需单独联调。

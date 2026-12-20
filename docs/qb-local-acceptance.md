# 青书 P1 / P2 服务端本地验收

2026-12-20 UTC · `1.0-dev` · 基线 `e74d999` 加当前工作区变更 · Go 1.25.6 / Linux amd64

**建议进入受控联调。** QB04 至 QB20 共 17 项。85 条场景中，63 条通过，22 条部分验证，复验后没有仍能复现的失败。公告催办有一处缺陷，已修复并复验。客户端、生产等价部署和内容治理仍需另验，本轮结果不能用于确认公开上线。

[下载可筛选结果表](qb-local-acceptance.xlsx) · [原始用例](business-p1-p2-acceptance.xlsx) · [设计入口](business-p1-p2.md) · [服务端接口](qb-server-api.md)

| 范围 | 功能数 | 场景数 | 通过 | 部分验证 | 仍失败 | 未执行 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| P1 · QB04–QB12 | 9 | 45 | 35 | 10 | 0 | 0 |
| P2 · QB13–QB20 | 8 | 40 | 28 | 12 | 0 | 0 |
| 合计 | 17 | 85 | 63 | 22 | 0 | 0 |

**查证方法**　结果表保留原矩阵前八列、编号和操作。打开「验收用例」，按 I 列筛选「部分验证」，在 J、K 列查看实测内容及缺口，按 L 列分派后续工作。M 列可跳到「测试索引」，按函数名查源文件和各环境的结果。索引列出 Go 测试日志中的耗时和常规运行结束时间，耗时包含环境准备和清理。每个场景可由多个断言共同验证，一个测试也可支持多个场景。

**判定口径**　通过表示本地服务端行为满足该场景可观察的预期。手机与电脑由同一账号的不同登录会话模拟。重试、延迟投递、时钟和故障注入按结果表注明的方式复现。缺少关键步骤或可观察结果的场景列为部分验证。全部功能仍需真机回归，业务指标、容量和线上延迟未在本轮测量。

## 发现与复验

### QB09-04 成员已确认仍多出一条未读

1. 三人群发布需确认公告，先投递原通知。管理员发起催办，暂停处理群事件。乙在投递前确认，丙保持待确认。
2. 首次观察到乙有两条未读，包含一条已失效的催办。读取时虽然隐藏了内容，未读数仍多计一条。已把原先的日志观察改为断言原通知编号与条数。
3. [Group](../internal/services/group/announcement.go) 给新催办事件加上 `announcement_nudge` 标记。[Space](../internal/services/space/inbox.go) 写收件箱前，经内部 `FilterAnnouncementNudges` 复核当前轮次、群状态、截止时间、成员代次和确认状态。校验失败返回错误供重试。[网格](../deploy/chart/values.yaml) 仅给 `space-projector` 新增该调用权限，网关未开放该方法。
4. [延迟投递和依赖故障复验](../tests/qb_group_acceptance_test.go) 中，乙只保留原通知，丙收到原通知和一次催办。依赖读取失败时无新增未读，恢复后重复投递不重复记账。退群重入者不会收到旧身份的催办。SQLite、MySQL、竞态检测均通过。

**剩余边界**　该检查仅处理带新标记的催办，不追溯清理已入库或无标记的旧事件。跨服务校验到收件箱写入之间仍可能发生确认，读时继续复核。客户端显示下一次可催时间尚未实测，QB09-04 仍记为部分验证。见[公告协议](qb-group-api.md)。

## 逐项结论与剩余工作

每项五条。下表尾号与结果表中的用例号一一对应，例如 QB04 的 05 对应 QB04-05。

| 编号与功能 | 通过 | 部分验证尾号 | 已验证的关键行为 | 尚需核对 |
| --- | ---: | --- | --- | --- |
| QB04 名额与候补 | 4 | 05 | 抢最后一席、到期递补、旧身份失效、截止毫秒拒绝 | 与 QB03 逐人改期应答衔接 |
| QB05 复制活动 | 5 | — | 真实投票仍归旧场，候补不继承，不选日期无写入，发卡丢回执可恢复 | 投票和候补分别用两场原活动验证 |
| QB06 自愿签到与反馈 | 4 | 01 | 开始时可签、结束时拒签、改期换轮、汇总阈值 | 真机无定位请求和缺席标签 |
| QB07 聊天图片 | 4 | 01 | 元数据清理、大小图权限、重复提交、归档与撤回 | 手机及电脑渲染 |
| QB08 稍后处理 | 5 | — | 重复保存不补已读、不改 AI 待回应、归档恢复、仅本人收到提醒 | 重连以新会话重新读取模拟 |
| QB09 公告确认 | 3 | 04、05 | 阅读与确认分开，投递前过滤已答者，旧轮失效 | 可催时间展示与失效通知跳转 |
| QB10 双人约见 | 5 | — | 双端选择竞争、各自保存、授权重建、撤回与过期 | 过期用调整卡片截止时间模拟 |
| QB11 备注与分组 | 1 | 01、02、04、05 | 非好友分组不增加访问权，对方和第三人读不到备注 | 本机检索、变更提示和分享页、删组重选、切号清理 |
| QB12 关注流 | 4 | 03 | 同毫秒稳定翻页、转私密后拒读、延迟拉黑事件不恢复关注 | 本地图片缓存清除 |
| QB13 聊天文件 | 4 | 01 | 断点续传、权限、隔离、检测超时、旧放行结果不能推翻新拒绝 | 真实 clamd 与病毒库、资料跳转 |
| QB14 讨论串 | 3 | 01、02 | 主线与讨论共用编号，跳读不补读中间消息，重放去重 | 旧客户端兼容、可见触发与游标落盘 |
| QB15 筹备认领 | 4 | 05 | 抢占、代完成拒绝、身份更新、AI 授权撤销 | 改期应答和筹备催办能力 |
| QB16 招募入群 | 3 | 01、02 | 公开响应脱敏、入口撤销、双入口去重、批准不自动报名 | 真机公开页、进度页和跳转 |
| QB17 活动相册 | 3 | 03、05 | 来源失效拦截、草稿不自动公开、导出需本人确认 | 缩略图清理及 QB22 违规副本联动下架 |
| QB18 推荐偏好 | 4 | 05 | 重置后旧互动不恢复、禁看限制保留、首屏异常可降级 | 同时改变聊天、日程和助手内容，核对全部排序输入 |
| QB19 入群链接 | 3 | 01、05 | 截止毫秒拒绝，撤销与审批换序，管理列表无密值 | 扫码登录恢复、来源头与代理和应用日志检查 |
| QB20 重复安排 | 4 | 02 | 时区换算、单次例外、旧版写入拒绝、取消后重放提醒不复活 | 上海时区的真机显示 |

## 回归与环境证据

- 本轮新增 26 个顶层验收测试，分布在[日历 9 个](../tests/qb_calendar_acceptance_test.go)、[群管理 6 个](../tests/qb_group_acceptance_test.go)、[消息媒体 5 个](../tests/qb_media_acceptance_test.go)、[个人协作 6 个](../tests/qb_personal_acceptance_test.go)。与已有 37 个专项测试合计 63 个。结果表另收录 4 个支撑场景的常规测试。专项测试数与通过的场景数恰好相同，统计口径独立。
- 常规与竞态检测各通过 **354 个顶层测试**，各有相同的 9 个环境依赖项跳过。按包路径和顶层函数名核对，不累计子测试、重复运行或无测试文件的包。以下按环境单独验证这 9 项，未将其计入全量通过数。
- `go build`、`go vet`、专项包静态检查、协议生成一致性、Helm 图表检查和 `git diff --check` 通过。Helm 3.17.3 提示可为图表补图标。


| 隔离环境 | 对应跳过项 | 实际观察与适用边界 |
| --- | ---: | --- |
| MySQL 8.0.44 | 3 | [批量摘要、并发首次追加](../internal/services/message-store/read_mysql_test.go)、[四分片迁移](../internal/services/message-store/reshard_test.go)通过。另分批跑完 63 个专项测试，按顶层函数去重。仅用临时 Go overlay 替换测试连接，每例独立建域库 |
| MySQL 主从 | 1 | [复制监控](../internal/replication/monitor_test.go)四次成功。正常时待处理和未接收均为 0，暂停 SQL 线程为 1 和 0，暂停接收线程为 1 和 1，恢复后均归零 |
| Elasticsearch 9.6.0 | 3 | [引擎读写](../internal/services/search/elastic_test.go)、[跨服务检索与自动修复](../tests/search_elastic_test.go)通过。仅验证依赖回归 |
| Kafka 3.9.1 | 1 | [异步写入](../tests/async_test.go)用两个本地网关入口与真实消息队列。等待积压探测就绪后，24 条群消息、私聊、重复提交及回执身份隔离通过。另验[双网关与会话撤销](../tests/transport_test.go)。两个入口共用应用运行时 |
| 本地 TLS | 1 | [HTTPS 与 WSS](../tests/ingress_test.go)验证主机名、测试证书、管理路径隔离、登录及命令。直连本地 TLS 服务，未经过真实 Istio Ingress |

常规测试使用[本地测试配置](../tests/api_test.go)，临时 SQLite、临时对象目录与模拟认证缓存。另在 Redis 7.2.5 复跑认证包的 6 个测试并开启竞态检测，NATS 2.11.17 [兴趣订阅重连](../internal/events/notify_batch_test.go)也在全量中执行。PDF 检测使用本地协议模拟和超时注入，AI 使用模拟模型或关闭模型。没有部署集群或修改外部业务库。

## 复验方法

在仓库根目录使用独立的本地测试环境。`helm` 和 `nats-server` 需在 `PATH` 中才能覆盖相应测试。避免把本地验收请求发往已有网关。

```sh
unset QS_TEST_HTTP QS_TEST_HTTP2 QS_TEST_ASYNC
go test -count=1 ./tests -run '^TestQB|^TestCalendarAcceptance'
go test -count=1 ./tests -run '^TestQB09Acceptance(DelayedNudge|NudgeRetry)$' -v
go test -p 2 -count=1 ./...
go test -p 2 -count=1 -race ./...
go build -p 2 ./cmd/...
go vet -p 2 -tags='drill load observe' ./...
make proto-check
helm lint deploy/chart
git diff --check
```

有本地 Docker 时，可单独运行 `make test-auth-redis`、`make test-summary-mysql`、`make test-elasticsearch`。这些命令不包含全部专项测试的 MySQL 重跑。复验复制状态、异步队列或实际入口时，分别按[复制测试](../internal/replication/monitor_test.go)、[异步测试](../tests/async_test.go)、[入口测试](../tests/ingress_test.go)指定隔离的测试实例。运行普通全量命令时，缺少这些依赖会跳过相应测试。

### 精确到毫秒的补验

常规测试调用真实时钟，设置截止时间与下一次业务检查之间可能跨过一毫秒。以下命令用临时覆盖文件为四个测试固定服务时钟，同时将签到测试数据调整到起点和终点。仓库源码保持不变。

```sh
python3 - <<'PY'
import json
from pathlib import Path
import subprocess
import tempfile

with tempfile.TemporaryDirectory() as directory:
    replacements = {}
    def override(name, before, after):
        path = Path(name).resolve()
        text = path.read_text()
        assert text.count(before) == 1, name
        target = Path(directory, path.name)
        target.write_text(text.replace(before, after))
        replacements[str(path)] = str(target)

    override("internal/platform/core.go",
             "func Now() int64 { return time.Now().UnixMilli() }",
             "var qbFixedMS = time.Now().UnixMilli()\nfunc Now() int64 { return qbFixedMS }")
    override("tests/qb_calendar_acceptance_test.go",
             "markEnded(t, f, id, p.Now()+59*minute)",
             "markEnded(t, f, id, p.Now()+60*minute)")
    checkin = '\n\tb.expect("ACTIVITY_CLOSED", "SetActivityCheckin"'
    override("tests/qb_calendar_test.go",
             "markEnded(t, f, id, p.Now()-1)" + checkin,
             "markEnded(t, f, id, p.Now())" + checkin)
    overlay = Path(directory, "clock.json")
    overlay.write_text(json.dumps({"Replace": replacements}))
    tests = ("^Test(CalendarAcceptanceOfferExpiry|QB19ExpiredBetweenPreviewAndSubmit|"
             "CalendarAcceptanceReports|QB06SelfReportAndSuppression)$")
    subprocess.run(["go", "test", "-count=1", "-overlay=" + str(overlay),
                    "./tests", "-run", tests, "-v"], check=True)
PY
```

## 联调安排

按主要核对方向分派 22 条部分验证用例。客户端联调 15 条，旧版兼容 1 条，活动规则 2 条，扫描器、内容治理、数据隔离、日志与隐私各 1 条。

1. **产品与服务端**先确认 QB03 改期应答及 QB15 催办范围。现有行为只验证了改期后保留认领、主动退出释放待办等已具备的能力。
2. **客户端与测试**用手机、桌面、旧版本各跑一轮。先查换号后备注与图片缓存、链接扫码恢复和公开页信息，再查时区、提醒与已读触发。按用例号补录设备版本及脱敏证据。
3. **平台与测试**接入真实扫描器、模型、独立网关进程与实际入口。验证 QB18 排序输入、QB19 来源头及日志不含不应传出的数据。用隔离账号和测试文件，记录组件版本、时间及去敏结果。
4. **内容治理与产品**联验 QB17-05 与 QB22。已公开的独立帖子在普通撤回后仍可读。需另验违规处置能否联动下架副本，完成前继续限制公开分享范围。

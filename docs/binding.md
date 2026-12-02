# Binding 与 Inflight

本文说明一轮调度如何进入后台绑定、超时后如何确认和重试，以及资源账怎样跟随真实集群更新。

## 调度交给绑定 Worker

```text
Buffer.Apply → Executor.Execute → Executor.Run
    → Inflight.Reserve：取得本轮容量名额
    → Filter → Score → Plan → Assume
    → Inflight.Submit：把 Attempt 交给绑定队列
    → 继续下一轮调度

Binding Worker
    → Report Binding → steps.Bind
    → 成功或恢复处理 → Report
    → 清除执行接收标记，归还 Slot
```

Slot 限制“正在调度、等待绑定、正在绑定”的总轮数。它和 ResourceCache 中的资源暂占是两件事：Worker 可以已经归还 Slot，结果未知的成员仍保留资源暂占。Slot 没有独立的超时清扫器。

同一 Unit 内按成员顺序提交 Bind，不同 Unit 之间通过固定 Worker 池并发。绑定请求包含 Pod namespace、名称、UID 和目标节点，使用 pods/binding API，不修改 Informer 的共享对象。

## 请求超时与主动确认

超时、网络错误、Conflict、5xx 都不能证明绑定失败。Handler 会先 GET 真实 Pod，按查询结果处理：

| 查询结果 | 行为 |
|---|---|
| 原 UID 已绑定到计划节点 | 确认成功，继续下一个成员 |
| 原 UID 尚未绑定 | 等待退避，再向原节点补发 Bind |
| 查询失败 | 退避后继续查询，不盲目补发 |
| 原 Pod 不存在、UID 已替换或正在删除 | 停止给旧对象补发，交给恢复流程 |
| 已绑定到其他节点 | 停止补发，交给恢复流程核对实际位置 |

重试不重新规划、不重新 Assume。明确的 Forbidden、InvalidSpec 等拒绝会停止补发；如果此前已经有未知结果，后来的明确拒绝不能据此证明早先请求也失败。

## 默认参数

| 参数 | 默认值 | 含义 |
|---|---|---|
| --max-inflight | 4 | 调度、等待绑定和正在绑定的总轮数上限 |
| --bind-workers | 2 | 同时处理绑定的 Worker 数量 |
| --bind-timeout | 30s | 从整轮首次开始 Bind 算起的唯一预算，不含排队和规划 |
| --bind-request-timeout | 3s | 单次 Bind 或 GET 的请求等待上限 |
| --bind-max-attempts | 5 | 每个成员包含首次发送的处理机会数，查询失败也消耗机会 |
| --bind-retry-backoff | 200ms | 初始重试间隔 |
| --bind-retry-max-backoff | 1.6s | 指数退避的最大间隔 |
| --bind-check-interval | 1s | 检查原截止时间和缓存确认、重试反馈的间隔 |

同一 Unit 内的成员共用原截止时间；重试与转入后台都不会重新获得 30 秒。次数可能先耗尽，这时 Worker 报告 Unknown、登记待核查记录后即可结束并归还 Slot。后台只看 Informer 已更新的资源账和原截止时间，不再额外发送 GET/Bind。

## 截止时间到达后

核查区分实际绑定与仍未确认的暂占。已确认绑定的成员保留实际占用，其余成员到期撤销暂占，再通过 Report 把结果交回 Buffer。Buffer 评估后组织回送与退避重试。Worker 返回时若原预算已经到期，立即执行回收。

bindingChecks 保留到最终反馈被 Buffer 接住。如果暂占已撤销但 Report 失败，记录处于 Released 状态；下次重报结果，不重复扣资源。反馈成功或已经过期后，CompleteBindingChecks 删除核查记录。

这里没有独立的 ForgetHistory、LRU 或已释放执行记录查询层，也不再提供 --bind-history-capacity 参数。

## Informer 与资源记账

Informer 收到已绑定 Pod 后，正常调用 ResourceCache.UpdatePod：按 UID 撤销已有账，再登记实际节点占用，清除暂占身份。即使旧执行的核查记录已经删除，晚到绑定仍按同一路径记账；不需要查找释放历史。

重复 Assume 沿用同一执行的相同计划；重复 UpdatePod 不重复累计；重复 Forget 跳过已经撤销的暂占；已转换为实际绑定的占用不会被旧 Forget 扣掉。节点 latch 与 Pod 归属协调都封装在 ResourceCache 内部。

Forget 只撤销本地资源暂占，不删除 Pod、不撤销 API Server 的实际绑定。到期释放和晚到通知之间，缓存可能低估实际占用；Informer 的后续更新会修正资源账，但不会自动撤销窗口内已经作出的其他放置决定。

## 当前恢复边界与退出

Atomic 的真实回滚尚未实现。超时回收路径当前保留已确认成员，只重试未确认后被释放的成员；这暂时放宽了 Atomic 的恢复语义。已有成员成功、另一个成员明确失败的部分绑定恢复仍可能报告 Blocked，不能将其描述成已经回滚成功。

退出时先停止接单，再等待 Worker 和其他后台循环结束，最后关闭 Buffer 的成功历史数据库。Context 取消会传给网络请求和退避等待，但不会强制终止不配合取消的代码；30 秒也不是整个 Slot 生命周期或整个进程的硬退出期限。

2026-12-02 的真实集群验证覆盖正常绑定、资源释放重试、真实 403、丢弃成功响应后主动 GET 确认，以及仅一个 Slot 时提前交还名额、到期回收后重试成功。main 退出等待异常尚未定位。删除 ForgetHistory 后再次出现时，临时诊断日志确认 Active、评估、Executor、Informer 已退出、数据库已关闭，main 也已经返回；父进程仍暂时无法回收到退出状态，进程呈 Zl。当前证据不支持把它解释成 Worker 或 WaitGroup 一直卡住；运行时及虚拟机进程退出层面仍需继续排查，不能宣称已修复。

源码入口：executor/inflight.go、executor/bind_fail.go、executor/binding_checks.go、steps/bind.go、resourcecache/binding_reclaim.go、resourcecache/observed.go，均位于 src/scheduler。

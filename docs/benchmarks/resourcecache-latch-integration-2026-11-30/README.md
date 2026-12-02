> 2026-12-02：ForgetHistory/LRU 已移除，checksMu 现在只保护待核查与反馈记录。本文保留 11 月 30 日接入时的实现说明与测量数据，详见当前 [绑定说明](../../binding.md)。

# ResourceCache 接入节点 latch

latch 完全封装在 resourcecache 包内部，Cache 的公开方法签名保持不变。Informer、Executor、Buffer 不获取 latch，也不需要调整调用方式。

## 节点资源如何组织

Cache.latch 按节点名保存 nodeEntry。每个条目用一把 Mutex 共同保护 NodeInfo、pods 和 assumed。三份账不再保存为 Cache 的三个全局 map。

Pod UID 到节点名的定位保存在 Cache.podNodes（sync.Map），完整对象仍只在节点条目中保存。同一 UID 的更新、Assume、Forget 先通过固定的 64 个锁条带协调位置归属，避免不同线程把同一个 Pod 同时放进不同节点；条带冲突会增加少量串行化，不给每个历史 Pod 永久保留锁。

## 一次操作的调用顺序

```text
外部仍然调用 UpdatePod / Assume / Forget 等原接口
    → 根据 Pod UID 获取有序的锁条带，固定本次操作的 Pod 位置
    → 找出旧节点与目标节点
    → 按节点名排序，一次拿齐相关节点 latch
    → 检查并修改这些节点内部的三份账
    → 如需修改绑定核查或 LRU，再获取短时 checksMu
    → 按相反顺序释放
```

Node 更新只获取该节点的 latch，不涉及 Pod 位置条带。不同节点的资源操作可以并行；同一节点的操作仍互斥。

绑定核查和 LRU 仍有独立的元数据 Mutex；它不覆盖整个资源缓存。涉及节点资源时统一遵循“Pod 条带 → 节点锁 → checksMu”，没有持有 checksMu 再获取节点锁的路径。

## 批量与快照语义

Assume 和 Forget 一次拿齐涉及节点的锁，在节点资源副本上处理整批，再提交实际接纳或撤销的成员。Atomic 任一成员不满足时不提交整批；Partial 仍沿用原来的部分接纳行为。

Snapshot 不改为逐节点独立采样。本版在目录稳定期间，按顺序拿齐当前节点锁，再释放目录锁并复制整份资源账。这样保留同一观察时刻的语义，不会读到跨节点批量提交一半的结果。拿齐锁之后新建的节点留给下次快照。

这意味着全量 Snapshot 仍会阻塞当前节点的写操作；本次优化主要允许不相交节点的日常更新并行，没有宣称快照已成为无锁或增量操作。

## 节点条目如何回收

目录维护条目的使用计数，持锁者和正在等锁的调用都计入。释放节点锁之后减少计数；节点对象已移除、Pod 账为空且使用计数为零，才移除目录条目。这样既不会永久积累空节点，也不会在旧锁仍有人等待时创建同名新锁。

## 检查与性能记录

全量 src 测试通过；ResourceCache、Informer、Executor、Steps、命令入口相关竞态测试通过。前两份报告分别是历史的 Mutex/RWMutex 对比与接入前的节点记账原型，不能当成当前完整缓存的提升幅度。

关键源码：

- src/scheduler/resourcecache/cache.go：Cache 的内部字段。
- src/scheduler/resourcecache/node_latch.go：节点锁、全量快照锁集合、条目回收。
- src/scheduler/resourcecache/resource_guard.go：Pod 位置协调与相关节点的获取。
- src/scheduler/resourcecache/assume.go、forget.go、observed.go、snapshot.go：公开入口的内部接线。
- src/scheduler/resourcecache/latch_integration_test.go：跨节点重复接纳、实际绑定位置校正、无关节点并行及快照完整性测试。

## 完整缓存的基准对比

使用相同的 BenchmarkCacheLockWorkload，固定一个串行调度线程、四个绑定线程、各一个 Pod/Node 事件线程。每 Unit 八个 Pod，25% 的 Unit 走 Forget，其他走绑定事件和完成后的删除。背景 Pod 更新分别为每 Unit 0、8、64 次；事件数量与处理完成量固定，结束前排空队列。

全局 Mutex 基线取自提交 65a0e33 的资源缓存，通过 Go overlay 仅将该旧版 RWMutex 换成 Mutex；latch 组使用当前生产实现。两组均执行当前相同的公开 API 基准。这里比较的是两套缓存组织方式，不能把所有差异都归因于某一条锁指令。

Windows/amd64，Ryzen 5 5600H，Go 1.25.10，GOMAXPROCS=4；每场景 benchtime=1s，重复五轮，交替先后顺序。无网络、无真实 List/Watch、无 Filter/Score/Plan 计算。这是缓存访问压力测试，不是实际调度器吞吐。

下表为五轮中位吞吐（Unit/s）：

| 资源账 / 事件量 | 全局 Mutex | 节点 latch | latch 相对变化 |
|---|---:|---:|---:|
| 32nodes_512pods / binding_only | 639.2 | 656.0 | +2.6% |
| 32nodes_512pods / events8 | 696.8 | 711.6 | +2.1% |
| 32nodes_512pods / events64 | 484.5 | 474.5 | -2.1% |
| 128nodes_4096pods / binding_only | 94.2 | 94.6 | +0.4% |
| 128nodes_4096pods / events8 | 91.7 | 103.1 | +12.5% |
| 128nodes_4096pods / events64 | 92.4 | 96.9 | +4.9% |

五轮最小到最大值如下。存在明显波动，没有做显著性检验，特别是几个百分点的差距不能解释为稳定收益。

| 场景 | 全局 Mutex 范围 | 节点 latch 范围 |
|---|---:|---:|
| 32nodes_512pods / binding_only | 544.5–818.4 | 463.9–813.7 |
| 32nodes_512pods / events8 | 513.2–726.7 | 487.3–756.4 |
| 32nodes_512pods / events64 | 310.8–520.6 | 443.0–480.9 |
| 128nodes_4096pods / binding_only | 89.3–98.6 | 82.7–103.8 |
| 128nodes_4096pods / events8 | 73.4–97.0 | 82.8–110.7 |
| 128nodes_4096pods / events64 | 83.5–95.6 | 89.8–105.7 |

完整缓存的增益远小于之前仅做节点记账的原型，因为串行调度仍需全量复制 Snapshot，Pod 位置协调、目录获取和锁集合管理也有成本。小资源账的高事件场景本轮中位吞吐略有下降，因此不能宣称细粒度锁对所有场景都有性能优势。

这次的明确收益是不同节点的资源操作可以并行，且没有改变公开调用方式和整批提交语义；还没有证明 ResourceCache 是整体调度器的主要瓶颈。

详细延迟、分配量和原始五轮数据见同目录 summary.json、Mutex.txt、NodeLatch.txt。

复现：

```powershell
./scripts/benchmark-resourcecache-locks.ps1 -Go A:/go_language/go1.25.10/bin/go.exe -BenchTime 1s -Repetitions 5 -CPUs 4
```

默认比较全局 Mutex 与当前 NodeLatch。若要重跑历史的两种全局锁，增加 -Modes RWMutex,Mutex；默认历史基线固定为 65a0e33，脚本不修改工作区生产文件。

完整并发负载的六个子场景也分别执行了 32 个 Unit 的 race 检查，全部通过，输出见 NodeLatch-race.txt。

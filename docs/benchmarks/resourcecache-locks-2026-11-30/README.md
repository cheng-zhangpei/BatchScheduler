> 本文记录接入前的历史测试；当前生产实现已接入节点 latch，见 [接入说明](../resourcecache-latch-integration-2026-11-30/README.md)。下文“尚未替换”等描述指当时的代码状态。

# ResourceCache 锁对比：2026-11-30

本轮比较当前 ResourceCache 使用 RWMutex 和 Mutex 的表现。六个场景中，Mutex 的中位吞吐都更高；更新频繁的场景差距更明显。五次测量之间也有明显波动，因此这些结果支持继续评估 Mutex，不能解释成任何机器、任何负载下都有同等提升。

生产代码的锁保持 RWMutex，本次只增加测试和复现脚本。

## 测的是哪段代码

直接调用真实 Cache.Snapshot、Assume、UpdatePod、UpdateNode、Forget；没有重新实现一份简化缓存。

构建两份测试程序：第一份使用原文件，第二份用 Go overlay 将 Cache.mu 从 sync.RWMutex 换成 sync.Mutex，并把两处文件内的 RLock/RUnlock 调用改成 Lock/Unlock。缓存业务代码和测试负载相同，不在生产调用中增加锁接口或运行时分支。

## 并发模型

- 一个串行调度协程，每个 Unit 读取一次全量 Snapshot，然后 Assume 八个 Pod。
- 四个 Binding Worker。75% 的 Unit 模拟成功，将绑定事件送到 Pod 事件线程；25% 调用 Forget，模拟已确认失败后的资源撤销。这个比例是压力测试参数，不是线上统计。
- 一个 Pod 事件线程，串行处理绑定事件与额外的状态更新。成功成员先 UpdatePod 确认占用，再 RemovePod 模拟短任务结束后的删除，保持资源账大小稳定。
- 一个 Node 事件线程，处理节点状态更新。
- 不运行定时核查线程；此次模型只有一个快照读取者，不测试多个规划线程同时取快照的场景。
- 三条工作 channel 容量均为 16；计时包含处理完所有已提交工作，不能靠积压未完成事件获得吞吐优势。
- 每轮结束检查暂占已清空，Pod 数量回到初始值；运行中的实际记账量会随有界流水线略有变化。

每种缓存规模测试三种事件量：

| 场景 | 每 Unit 额外 Pod 更新 | Node 更新 |
|---|---:|---|
| binding_only | 0 | 无 |
| events8 | 8 | 每 16 个 Unit 一次 |
| events64 | 64 | 每 2 个 Unit 一次 |

binding_only 仍有 Assume、绑定事件、Pod 删除及失败 Forget，不是纯读取。

初始规模分别为 32 节点 / 512 Pod、128 节点 / 4096 Pod。节点容量有意设置充足，以隔离锁与缓存操作成本，不让资源不足改变完成的工作量。

## 环境与执行方式

Windows/amd64，AMD Ryzen 5 5600H，6 核 / 12 逻辑处理器；Go 1.25.10；固定 GOMAXPROCS=4。每场景 benchtime=1s，重复五轮，两种锁交替先后顺序。

不包含 API Server 网络延迟、真实 Informer 的 List/Watch 以及 Filter、Score、Plan 的计算时间。这是本机缓存饱和压力测试，不能把 Unit/s 当成集群实际调度能力，也不能直接外推 Linux 的性能差距。

## 吞吐结果

单位为 Unit/s，每个 Unit 为八个 Pod。表内为五次独立测量的中位数；差值按中位吞吐相除计算，没有做显著性检验。

| 场景 | RWMutex | Mutex | Mutex 相对变化 |
|---|---:|---:|---:|
| 32nodes_512pods / binding_only | 581.2 | 655.9 | +12.9% |
| 32nodes_512pods / events8 | 610.3 | 675.7 | +10.7% |
| 32nodes_512pods / events64 | 292.7 | 450.3 | +53.8% |
| 128nodes_4096pods / binding_only | 90.7 | 99.0 | +9.2% |
| 128nodes_4096pods / events8 | 76.6 | 85.1 | +11.1% |
| 128nodes_4096pods / events64 | 76.2 | 98.6 | +29.4% |

五轮吞吐的最小值到最大值如下。区间重叠明显，不能用某一轮的最快值替代总体结论。

| 场景 | RWMutex 范围 | Mutex 范围 |
|---|---:|---:|
| 32nodes_512pods / binding_only | 292.8–643.8 | 575.0–784.5 |
| 32nodes_512pods / events8 | 350.5–681.9 | 388.4–789.6 |
| 32nodes_512pods / events64 | 177.9–399.2 | 395.8–606.9 |
| 128nodes_4096pods / binding_only | 71.7–106.6 | 91.4–103.0 |
| 128nodes_4096pods / events8 | 66.1–111.4 | 52.5–118.5 |
| 128nodes_4096pods / events64 | 61.4–93.2 | 82.4–101.3 |

## 调用延迟

下表单位毫秒，均为每轮 P95 再取五轮中位数；每格顺序为 RWMutex / Mutex。它们是整个方法调用的耗时，包含等待锁、复制、记账、运行时调度等，不是纯粹的锁等待时间。原始日志还有均值及 P99。

| 场景 | Snapshot P95 | Assume P95 |
|---|---:|---:|
| 32nodes_512pods / binding_only | 3.53 / 3.36 | 1.35 / 1.00 |
| 32nodes_512pods / events8 | 3.38 / 3.02 | 1.51 / 1.01 |
| 32nodes_512pods / events64 | 4.55 / 3.51 | 2.00 / 1.01 |
| 128nodes_4096pods / binding_only | 19.16 / 15.78 | 1.02 / 1.01 |
| 128nodes_4096pods / events8 | 24.36 / 20.13 | 2.00 / 1.01 |
| 128nodes_4096pods / events64 | 22.59 / 16.90 | 3.51 / 1.01 |

部分很短的 Assume 样本在本机计时中显示为 0；这不表示没有耗时，不使用它们的 P50 解释锁的纳秒级成本。单轮较大缓存的样本数量也有限，尾延迟只能作初步观察。

## 这些结果说明什么

1. 当前单个主要快照读取者的模型里，Mutex 没有出现中位吞吐下降；高事件量下，本轮中位吞吐提高约 29%–54%。这支持“当前并发结构不一定能发挥并行读的收益”的判断，但没有证明提升全部来自读写锁本身的指令开销；排队行为、分配及运行时调度也会影响结果。
2. 两种锁都会在快照方法里复制全量节点账和已绑定 Pod。资源账增大时，整个测试负载每 Unit 的分配由约 1.3–1.7 MB 增至约 9.7–10.1 MB，换锁没有消除这部分工作。这是后续应独立测量的优化方向。
3. 本轮没有完整调度器的 CPU、锁等待占比数据，不能据此宣布 ResourceCache 是整个调度器的最大瓶颈；也没有测试细粒度锁、多读者或增量快照。

## 复现

在仓库根目录，用 PowerShell 运行：

```powershell
./scripts/benchmark-resourcecache-locks.ps1 -Go A:/go_language/go1.25.10/bin/go.exe -BenchTime 1s -Repetitions 5 -CPUs 4 -Modes RWMutex,Mutex
```

脚本把覆盖文件、测试程序和原始结果写入被 Git 忽略的 .batchscheduler/lock-benchmark/时间目录。本次正式数据另外保存在此文档同目录。

并发正确性检查可以单独运行，不能使用 race 模式的数据作性能比较：

```powershell
./scripts/benchmark-resourcecache-locks.ps1 -Go A:/go_language/go1.25.10/bin/go.exe -BenchTime 32x -Repetitions 1 -CPUs 4 -Modes RWMutex,Mutex -Race
```

测试源码：src/scheduler/resourcecache/lock_benchmark_test.go。

## 正确性检查结果

两种锁均通过：

- 六个场景分别固定执行 32 个 Unit，开启 race detector；原始输出见 race-RWMutex.txt、race-Mutex.txt，仅用于检查竞态，不参与性能汇总。
- 使用对应的 race 测试程序执行 ResourceCache 原有全部 Test 测试，均返回 PASS。

未启动虚拟机、未修改生产锁，未改动调度策略。

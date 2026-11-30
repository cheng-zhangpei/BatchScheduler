// Package resourcecache 保存调度器共享的节点资源账，包括真实绑定和本地暂占。
// 每轮 Filter 从这里取快照；Assume 在选定计划后更新这里，供下一轮调度看到占用。
// informer 校正真实占用，Filter 取本轮快照，执行器通过 Assume 登记、通过 Forget 撤销本轮暂占。
package resourcecache

import (
	"sync"

	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Assumption 记录一个 Pod 在哪次执行中暂占了哪个节点。
// Pod 保存独立副本，Spec.NodeName 是选定节点，资源申请和端口声明是记账依据。
// Forget 根据这份记录撤销暂占；确认真实绑定后，实际占用继续保留，只取消暂占身份。
type Assumption struct {
	Unit     workqueue.UnitKey // 哪个调度单元。
	ActionID string            // 该单元的哪次执行。
	Pod      *corev1.Pod       // 带目标节点的完整 Pod 副本，不修改 informer 中的对象。
}

// Cache 跨调度轮次保存节点总账、已记账 Pod 索引和暂占明细。
// 它只管理资源占用；Buffer 仍通过 Report 维护执行进度。
type Cache struct {
	// 每个节点的资源总账、Pod、暂占都由该节点的 latch 保护。
	latch *nodeLatch
	// UID → 节点名，只用于定位。Pod 的完整对象和暂占明细在节点账内。
	podNodes sync.Map
	// 同 UID 的操作先串行，再找节点并获取 latch，防止在不同节点重复记账。
	// 固定条带避免给每个历史 Pod 永久保存一把锁。
	podLocks [64]sync.Mutex
	// 绑定核查和 LRU 是独立的元数据；同时操作资源时，先拿节点锁，再拿 checksMu。
	checksMu sync.Mutex

	// 超时核查分两处存：仍保留暂占的留在 bindingChecks；释放后的移到有界 LRU。
	// bindingCheckPods 按 UID 找到核查记录，删除通知不用遍历所有待核查任务。
	bindingChecks    map[BindingCheckKey]BindingCheck
	bindingCheckPods map[types.UID]map[BindingCheckKey]struct{}
	releasedChecks   *bindingCheckHistory
}

// New 创建空资源账，由 informer 的初始事件填入节点和已有绑定。
func New() *Cache {
	return &Cache{
		latch:            newNodeLatch(),
		bindingChecks:    make(map[BindingCheckKey]BindingCheck),
		bindingCheckPods: make(map[types.UID]map[BindingCheckKey]struct{}),
		releasedChecks:   newBindingCheckHistory(DefaultBindingCheckPolicy().ReleasedCapacity),
	}
}

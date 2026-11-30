package resourcecache

import (
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

// nodeAccount 把同一节点的三份账放在一起，由 nodeEntry.mu 一起保护。
// info 保存累计资源占用；pods 保存记账依据；assumed 标出其中哪些是本地暂占。
// 同一个 Pod 在 info 中只计算一次，从暂占转为真实绑定时只需取消 assumed 身份。
type nodeAccount struct {
	info    *framework.NodeInfo
	pods    map[types.UID]*corev1.Pod
	assumed map[types.UID]Assumption
}

type nodeEntry struct {
	name    string
	mu      sync.Mutex
	refs    int // 由目录锁保护，包含持锁者以及正在等待节点锁的调用。
	account nodeAccount
}

// nodeLatch 用节点名找到同一份资源账和同一把锁。
// 节点名作为 key，不使用 NodeInfo 指针：Assume 会用新的 NodeInfo 副本替换旧账。
// mu 只保护目录查询和创建，不覆盖节点资源的检查、复制或修改。
type nodeLatch struct {
	mu    sync.Mutex
	nodes map[string]*nodeEntry
}

func newNodeLatch() *nodeLatch {
	return &nodeLatch{nodes: make(map[string]*nodeEntry)}
}

// acquire 一次拿到涉及节点的全部锁，返回后才能开始检查和提交这批资源。
// 单节点更新传一个名字；跨节点 Batch Assume/Forget 传全部相关名字。
// 先去重、按名称排序，所有调用使用相同顺序，避免 A 等 B、B 又等 A。
// 调用者应一次传齐节点，不能拿着一个 guard 再 acquire 其他节点。
func (l *nodeLatch) acquire(names ...string) *nodeGuard {
	ordered := slices.Clone(names)
	slices.Sort(ordered)
	ordered = slices.Compact(ordered)
	guard := &nodeGuard{entries: make([]*nodeEntry, 0, len(ordered))}

	l.mu.Lock()
	for _, name := range ordered {
		entry := l.nodes[name]
		if entry == nil {
			entry = &nodeEntry{name: name, account: nodeAccount{
				info:    framework.NewNodeInfo(),
				pods:    make(map[types.UID]*corev1.Pod),
				assumed: make(map[types.UID]Assumption),
			}}
			l.nodes[name] = entry
		}
		guard.entries = append(guard.entries, entry)
		entry.refs++
	}
	l.mu.Unlock()
	guard.owner = l

	// 等节点锁时已经放开目录锁，因此 Node1 忙不会阻止其他调用找到 Node2。
	for _, entry := range guard.entries {
		entry.mu.Lock()
	}
	return guard
}

// nodeGuard 表示本次操作已经拿到哪些节点的锁。
// account 返回的资源只在 release 前使用，不能留给其他协程直接修改。
type nodeGuard struct {
	owner   *nodeLatch
	entries []*nodeEntry
}

// acquireAll 在目录稳定期间拿齐节点锁，确定 Snapshot 的统一观察时刻。
// 拿齐后放开目录锁再复制；此后新增的节点属于下一次快照。
// 节点操作释放节点锁后才回收目录引用，因此这里不会等一个持锁又等待目录的调用。
func (l *nodeLatch) acquireAll() *nodeGuard {
	l.mu.Lock()
	names := make([]string, 0, len(l.nodes))
	for name := range l.nodes {
		names = append(names, name)
	}
	slices.Sort(names)
	g := &nodeGuard{owner: l, entries: make([]*nodeEntry, 0, len(names))}
	for _, name := range names {
		e := l.nodes[name]
		e.refs++
		g.entries = append(g.entries, e)
	}
	for _, entry := range g.entries {
		entry.mu.Lock()
	}
	l.mu.Unlock()
	return g
}

func (g *nodeGuard) account(name string) *nodeAccount {
	for _, entry := range g.entries {
		if entry.name == name {
			return &entry.account
		}
	}
	panic("访问了本次没有加锁的节点: " + name)
}

func (g *nodeGuard) release() {
	for i := len(g.entries) - 1; i >= 0; i-- {
		g.entries[i].mu.Unlock()
	}
	g.owner.mu.Lock()
	for _, entry := range g.entries {
		entry.refs--
		// 无持锁者、无等待者时才检查空账并移除条目；不能让同一节点出现两把锁。
		if entry.refs == 0 && entry.account.info.Node() == nil && len(entry.account.pods) == 0 {
			delete(g.owner.nodes, entry.name)
		}
	}
	g.owner.mu.Unlock()
}

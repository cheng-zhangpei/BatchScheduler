package resourcecache

import (
	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
)

// Snapshot 是一轮调度看到的资源账。
// Nodes 包含真实占用和暂占；BoundPods 只列已确认绑定的 Pod，用来寻找同组运行成员。
type Snapshot struct {
	Nodes     map[string]fwk.NodeInfo
	BoundPods []*corev1.Pod
}

// Snapshot 一次取出节点资源和已绑定成员，避免两次读取夹入新的资源变更。
func (c *Cache) Snapshot() Snapshot {
	g := c.latch.acquireAll()
	defer g.release()
	view := Snapshot{Nodes: snapshotNodes(g)}
	for _, entry := range g.entries {
		if view.Nodes[entry.name] == nil {
			continue
		}
		for uid, pod := range entry.account.pods {
			if _, assumed := entry.account.assumed[uid]; !assumed {
				view.BoundPods = append(view.BoundPods, pod.DeepCopy())
			}
		}
	}
	return view
}

// SnapshotNodeInfos 返回资源统计和 Pod 列表的副本，查看时不会改动共享总账。
// 还没收到 Node 的占位账不作为可调度节点；其中的 Pod 占用继续保留。
// 与上游 Snapshot 一样，副本中的 Pod/Node 对象仍共享，只能读取。
func (c *Cache) SnapshotNodeInfos() map[string]fwk.NodeInfo {
	g := c.latch.acquireAll()
	defer g.release()
	return snapshotNodes(g)
}

// snapshotNodes 复制已全部锁住的节点账，两个快照入口都使用同一份锁集合。
func snapshotNodes(g *nodeGuard) map[string]fwk.NodeInfo {
	nodes := make(map[string]fwk.NodeInfo, len(g.entries))
	for _, entry := range g.entries {
		info := entry.account.info
		if info.Node() != nil {
			nodes[entry.name] = info.Snapshot()
		}
	}
	return nodes
}

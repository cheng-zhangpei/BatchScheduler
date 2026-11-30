package resourcecache

import (
	"slices"

	"k8s.io/apimachinery/pkg/types"
)

// resourceGuard 固定本次 Pod 的位置归属，并锁住这些 Pod 当前和即将使用的节点。
// 获取顺序统一为 Pod 条带 → 节点名顺序 →（需要时）绑定核查元数据锁。
type resourceGuard struct {
	cache   *Cache
	stripes []int
	nodes   *nodeGuard
}

func (c *Cache) lockResources(uids []types.UID, targets ...string) *resourceGuard {
	g := &resourceGuard{cache: c, stripes: make([]int, 0, len(uids))}
	for _, uid := range uids {
		// 稳定散列只决定锁条带，不影响资源和节点的实际归属。
		var hash uint32 = 2166136261
		for i := range len(uid) {
			hash = (hash ^ uint32(uid[i])) * 16777619
		}
		g.stripes = append(g.stripes, int(hash%uint32(len(c.podLocks))))
	}
	slices.Sort(g.stripes)
	g.stripes = slices.Compact(g.stripes)
	for _, stripe := range g.stripes {
		c.podLocks[stripe].Lock()
	}
	// 位置归属已固定；把旧节点和目标节点一起锁住，允许真实绑定校正旧暂占位置。
	names := slices.Clone(targets)
	for _, uid := range uids {
		if name, ok := c.podNodes.Load(uid); ok {
			names = append(names, name.(string))
		}
	}
	g.nodes = c.latch.acquire(names...)
	return g
}

func (g *resourceGuard) podAccount(uid types.UID) *nodeAccount {
	if name, ok := g.cache.podNodes.Load(uid); ok {
		return g.nodes.account(name.(string))
	}
	return nil
}

func (g *resourceGuard) release() {
	g.nodes.release()
	for i := len(g.stripes) - 1; i >= 0; i-- {
		g.cache.podLocks[g.stripes[i]].Unlock()
	}
}

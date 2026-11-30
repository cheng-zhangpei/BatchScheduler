package resourcecache

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// 测试通过同一份节点锁集合检查内部总账，不在生产代码里维护重复的全局 Pod map。
func inspectCache(c *Cache) (int, map[types.UID]*corev1.Pod, map[types.UID]Assumption) {
	g := c.latch.acquireAll()
	defer g.release()
	pods, assumed := make(map[types.UID]*corev1.Pod), make(map[types.UID]Assumption)
	for _, e := range g.entries {
		for uid, pod := range e.account.pods {
			pods[uid] = pod
		}
		for uid, record := range e.account.assumed {
			assumed[uid] = record
		}
	}
	return len(g.entries), pods, assumed
}

func testPods(c *Cache) map[types.UID]*corev1.Pod   { _, pods, _ := inspectCache(c); return pods }
func testAssumed(c *Cache) map[types.UID]Assumption { _, _, assumed := inspectCache(c); return assumed }
func testNodeCount(c *Cache) int                    { count, _, _ := inspectCache(c); return count }

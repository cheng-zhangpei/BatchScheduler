package resourcecache

import (
	"fmt"

	"batchscheduler/src/workqueue"
	"k8s.io/apimachinery/pkg/types"
)

// ConfirmBoundMembers 接住执行器已经确认成功的成员，不必等 informer 再次通知。
// 节点总账原本就包含这些占用；这里只取消暂占身份，不重新累加资源。
func (c *Cache) ConfirmBoundMembers(unit workqueue.UnitKey, actionID string, members []workqueue.PodRef) error {
	uids := make([]types.UID, 0, len(members))
	for _, ref := range members {
		uids = append(uids, ref.UID)
	}
	g := c.lockResources(uids)
	defer g.release()
	for _, ref := range members {
		a := g.podAccount(ref.UID)
		if a == nil {
			continue
		}
		if assumption, exists := a.assumed[ref.UID]; exists &&
			(assumption.Unit != unit || assumption.ActionID != actionID || assumption.Pod.Name != ref.Name) {
			return fmt.Errorf("已确认成员 %s 的暂占属于其他执行", ref.Name)
		}
	}
	c.checksMu.Lock()
	defer c.checksMu.Unlock()
	for _, ref := range members {
		a := g.podAccount(ref.UID)
		if a == nil {
			continue
		}
		delete(a.assumed, ref.UID)
		if pod := a.pods[ref.UID]; pod != nil && !c.releasedChecks.empty() {
			c.releasedChecks.observeBound(pod)
		}
	}
	return nil
}

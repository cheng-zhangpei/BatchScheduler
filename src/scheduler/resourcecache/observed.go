package resourcecache

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
)

// UpdateNode 填入节点容量和属性，保留已经记入的 Pod 占用。
// Pod 初始事件可能先到，不能因为 Node 后到就重建一份空账。
func (c *Cache) UpdateNode(node *corev1.Node) {
	copy := node.DeepCopy()
	g := c.latch.acquire(node.Name)
	defer g.release()
	g.account(node.Name).info.SetNode(copy)
}

// RemoveNode 将节点移出可调度视图；原 Pod 的账等各自删除通知到来再清理。
func (c *Cache) RemoveNode(node *corev1.Node) {
	g := c.latch.acquire(node.Name)
	defer g.release()
	info := g.account(node.Name).info
	if info.Node() == nil || info.Node().UID != node.UID {
		return
	}
	info.RemoveNode()
	// 无 Pod 的空节点条目由 guard.release 在最后一个使用者离开后回收。
}

// UpdatePod 只把已绑定 Pod 计入资源账，不限制 namespace、调度器或所属组。
// 同一个 UID 再次到来时，先撤销旧记录，再按新对象记入，避免重复累加资源。
func (c *Cache) UpdatePod(pod *corev1.Pod) error {
	if pod.Spec.NodeName == "" {
		// 未绑定通知不移除历史；仍需等待可能晚到的绑定。
		return nil
	}
	if pod.UID == "" {
		return fmt.Errorf("已绑定 Pod %s/%s 缺少 UID", pod.Namespace, pod.Name)
	}
	copy := pod.DeepCopy()
	g := c.lockResources([]types.UID{copy.UID}, copy.Spec.NodeName)
	defer g.release()
	return c.updatePod(g, copy)
}

// updatePod 先撤销旧节点占用，再登记真实节点；两个节点都已由 guard 锁住。
func (c *Cache) updatePod(g *resourceGuard, copy *corev1.Pod) error {
	if err := c.removePod(g, copy.UID); err != nil {
		return err
	}
	a := g.nodes.account(copy.Spec.NodeName)
	a.info.AddPod(copy)
	a.pods[copy.UID] = copy
	c.podNodes.Store(copy.UID, copy.Spec.NodeName)
	// 真实绑定接住同一个 Pod 后，只取消暂占身份，上面已经保留它的实际占用。
	delete(a.assumed, copy.UID)
	c.checksMu.Lock()
	defer c.checksMu.Unlock()
	if !c.releasedChecks.empty() {
		// 先更新实际资源账，再结束该 Pod 的历史跟踪。没有历史时直接跳过。
		c.releasedChecks.observeBound(copy)
	}
	return nil
}

// RemovePod 根据 UID 撤销当前记录；重复删除不会再扣一次资源。
func (c *Cache) RemovePod(pod *corev1.Pod) error {
	g := c.lockResources([]types.UID{pod.UID})
	defer g.release()
	if err := c.removePod(g, pod.UID); err != nil {
		return err
	}
	c.checksMu.Lock()
	defer c.checksMu.Unlock()
	for key := range c.bindingCheckPods[pod.UID] {
		check := c.bindingChecks[key]
		check.State = BindingCheckGone
		c.bindingChecks[key] = check
	}
	if !c.releasedChecks.empty() {
		c.releasedChecks.observeBound(pod) // 原 UID 已删除，也不必再等待晚到绑定。
	}
	return nil
}

// removePod 用保存的旧 Pod 撤销占用，不依赖删除事件里的资源字段。
// 调用者已固定这个 UID 的位置，并锁住对应节点。
func (c *Cache) removePod(g *resourceGuard, uid types.UID) error {
	a := g.podAccount(uid)
	if a == nil {
		return nil
	}
	previous := a.pods[uid]
	if err := a.info.RemovePod(klog.Background(), previous); err != nil {
		return err
	}
	delete(a.pods, uid)
	delete(a.assumed, uid)
	c.podNodes.Delete(uid)
	return nil
}

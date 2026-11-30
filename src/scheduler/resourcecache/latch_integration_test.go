package resourcecache

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

func cacheWithTwoNodes() *Cache {
	c := New()
	for _, name := range []string{"a", "b"} {
		node := observedNode()
		node.Name = name
		c.UpdateNode(node)
	}
	return c
}

func TestCacheUnrelatedNodeUpdateDoesNotWait(t *testing.T) {
	c := cacheWithTwoNodes()
	g := c.latch.acquire("a")
	pod := observedPod()
	pod.Spec.NodeName = "b"
	done := make(chan error, 1)
	go func() { done <- c.UpdatePod(pod) }()
	select {
	case err := <-done:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(3 * time.Second):
		t.Error("更新 b 仍然在等待无关节点 a 的锁")
	}
	g.release()
}

func TestCacheSameUIDCannotAssumeOnTwoNodes(t *testing.T) {
	c := cacheWithTwoNodes()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, name := range []string{"a", "b"} {
		go func() {
			pod := observedPod()
			pod.Spec.NodeName = name
			a := assumptionFor(pod)
			a.Unit.ID = name
			<-start
			results <- c.Assume([]Assumption{a})
		}()
	}
	close(start)
	accepted := 0
	for range 2 {
		if <-results == nil {
			accepted++
		}
	}
	_, pods, assumed := inspectCache(c)
	if accepted != 1 || len(pods) != 1 || len(assumed) != 1 {
		t.Fatal("同一 Pod 被两个节点分别接纳")
	}
	s := c.Snapshot()
	if s.Nodes["a"].GetRequested().GetMilliCPU()+s.Nodes["b"].GetRequested().GetMilliCPU() != 2000 {
		t.Fatal("同一 Pod 在两个节点重复扣账")
	}
}

func TestCacheBindingMovesOldAssumptionToActualNode(t *testing.T) {
	c := cacheWithTwoNodes()
	pod := observedPod()
	pod.Spec.NodeName = "a"
	a := assumptionFor(pod)
	if err := c.Assume([]Assumption{a}); err != nil {
		t.Fatal(err)
	}
	pod.Spec.NodeName = "b"
	if err := c.UpdatePod(pod); err != nil {
		t.Fatal(err)
	}
	s := c.Snapshot()
	if s.Nodes["a"].GetRequested().GetMilliCPU() != 0 || s.Nodes["b"].GetRequested().GetMilliCPU() != 2000 || len(s.BoundPods) != 1 || len(testAssumed(c)) != 0 {
		t.Fatal("真实绑定没有同时撤销旧节点暂占并记入新节点")
	}
}

func TestCacheSnapshotNeverSeesHalfBatch(t *testing.T) {
	c := cacheWithTwoNodes()
	batch := assumptionBatch()
	batch[0].Pod.Spec.NodeName, batch[1].Pod.Spec.NodeName = "a", "b"
	refs := assumptionRefs(batch)
	done, failures := make(chan struct{}), make(chan error, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		for range 100 {
			if err := c.Assume(batch); err != nil {
				failures <- err
				return
			}
			runtime.Gosched()
			if err := c.Forget(batch[0].Unit, batch[0].ActionID, refs); err != nil {
				failures <- err
				return
			}
		}
	}()
	for {
		s := c.Snapshot()
		a, b := s.Nodes["a"].GetRequested().GetMilliCPU(), s.Nodes["b"].GetRequested().GetMilliCPU()
		if a != b {
			t.Errorf("Snapshot 读到了半批提交: a=%d b=%d", a, b)
			break
		}
		select {
		case <-done:
			goto finished
		default:
		}
	}
finished:
	wg.Wait()
	select {
	case err := <-failures:
		t.Fatal(err)
	default:
	}
}

func TestCacheReclaimsUnusedNodeEntries(t *testing.T) {
	c := New()
	for i := range 100 {
		node := observedNode()
		node.Name = fmt.Sprintf("node-%d", i)
		c.UpdateNode(node)
		c.RemoveNode(node)
	}
	if testNodeCount(c) != 0 {
		t.Fatal("空节点条目没有回收")
	}
}

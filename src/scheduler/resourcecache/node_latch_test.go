package resourcecache

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
)

func TestNodeLatchBindsNodePodsAndAssumptions(t *testing.T) {
	l := newNodeLatch()
	pod := observedPod()
	g := l.acquire(pod.Spec.NodeName)
	a := g.account(pod.Spec.NodeName)
	a.info.SetNode(observedNode())
	a.info.AddPod(pod)
	a.pods[pod.UID] = pod
	a.assumed[pod.UID] = assumptionFor(pod)
	g.release()

	g = l.acquire(pod.Spec.NodeName)
	defer g.release()
	a = g.account(pod.Spec.NodeName)
	if a.info.Requested.MilliCPU != 2000 || a.pods[pod.UID] != pod || a.assumed[pod.UID].Pod != pod {
		t.Fatal("同一节点没有保留对应的资源账、Pod 和暂占")
	}
	delete(a.assumed, pod.UID)
	if a.info.Requested.MilliCPU != 2000 || len(a.pods) != 1 {
		t.Fatal("取消暂占身份不应扣除已经绑定的实际资源")
	}
}

func TestNodeLatchSameNodeProtectsAllAccounts(t *testing.T) {
	l := newNodeLatch()
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pod := observedPod()
			pod.Name = fmt.Sprintf("worker-%d", worker)
			pod.UID = types.UID(pod.Name)
			for range 50 {
				g := l.acquire(pod.Spec.NodeName)
				a := g.account(pod.Spec.NodeName)
				a.info.AddPod(pod)
				a.pods[pod.UID] = pod
				a.assumed[pod.UID] = assumptionFor(pod)
				runtime.Gosched() // 让其他调用有机会争抢同一个节点。
				if len(a.pods) != 1 || len(a.assumed) != 1 || a.info.Requested.MilliCPU != 2000 {
					t.Error("同节点的调用同时进入，三份账没有被一起保护")
				}
				if err := a.info.RemovePod(klog.Background(), pod); err != nil {
					t.Error(err)
				}
				delete(a.pods, pod.UID)
				delete(a.assumed, pod.UID)
				g.release()
			}
		}()
	}
	wg.Wait()
	g := l.acquire("node-a")
	defer g.release()
	a := g.account("node-a")
	if len(a.pods) != 0 || len(a.assumed) != 0 || a.info.Requested.MilliCPU != 0 {
		t.Fatal("操作结束后有残留记账")
	}
}

func TestNodeLatchUnrelatedNodeProgressesWhileAnotherWaits(t *testing.T) {
	l := newNodeLatch()
	a := l.acquire("a")
	var wg sync.WaitGroup
	waiting, acquiredB := make(chan struct{}), make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		close(waiting)
		g := l.acquire("a")
		g.release()
	}()
	<-waiting
	wg.Add(1)
	go func() {
		defer wg.Done()
		g := l.acquire("b")
		close(acquiredB)
		g.release()
	}()
	// 即使 a 已被占用、另一个调用还在等 a，b 也应能够完成。
	select {
	case <-acquiredB:
	case <-time.After(3 * time.Second):
		t.Error("等待 a 的调用占住了目录锁，导致 b 也被堵住")
	}
	a.release()
	wg.Wait()
}

func TestNodeLatchOrdersAndDeduplicatesMultipleNodes(t *testing.T) {
	l := newNodeLatch()
	g := l.acquire("b", "a", "b")
	if len(g.entries) != 2 || g.entries[0].name != "a" || g.entries[1].name != "b" {
		t.Fatal("多节点锁没有排序或去重")
	}
	g.release()

	done := make(chan struct{}, 2)
	for _, names := range [][]string{{"a", "b"}, {"b", "a"}} {
		go func() {
			for range 100 {
				g := l.acquire(names...)
				runtime.Gosched()
				g.release()
			}
			done <- struct{}{}
		}()
	}
	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()
	for range 2 {
		select {
		case <-done:
		case <-timer.C:
			t.Fatal("反向请求同一组节点的锁发生死锁")
		}
	}
}

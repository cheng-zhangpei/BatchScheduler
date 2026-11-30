package resourcecache

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
)

// BenchmarkNodeLatchAccounting compares only the per-node accounting prototype.
// Both variants add/remove two Pods and update their Pod/Assumption maps under
// their locks. One uses a global Mutex; the other acquires the affected nodes.
// It deliberately excludes Snapshot, UID routing and binding history, so its
// throughput must not be presented as a speedup of the existing ResourceCache.
func BenchmarkNodeLatchAccounting(b *testing.B) {
	for _, mode := range []string{"GlobalMutex", "NodeLatch"} {
		b.Run(mode, func(b *testing.B) {
			for _, size := range []struct {
				name  string
				nodes int
			}{{"same_node", 1}, {"shared_pairs", 4}, {"disjoint_pairs", 64}} {
				b.Run(size.name, func(b *testing.B) {
					benchmarkNodeLatchAccounting(b, mode, size.nodes)
				})
			}
		})
	}
}

func benchmarkNodeLatchAccounting(b *testing.B, mode string, nodeCount int) {
	l := newNodeLatch()
	names := make([]string, nodeCount)
	for i := range names {
		names[i] = fmt.Sprintf("node-%d", i)
		g := l.acquire(names[i])
		for p := range 16 {
			pod := benchmarkCachePod(fmt.Sprintf("existing-%d-%d", i, p), names[i])
			a := g.account(names[i])
			a.info.AddPod(pod)
			a.pods[pod.UID] = pod
		}
		g.release()
	}
	var global sync.Mutex
	var nextWorker atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		worker := int(nextWorker.Add(1) - 1)
		selected := []string{names[worker*2%nodeCount], names[(worker*2+1)%nodeCount]}
		pods := []*corev1.Pod{
			benchmarkCachePod(fmt.Sprintf("worker-%d-a", worker), selected[0]),
			benchmarkCachePod(fmt.Sprintf("worker-%d-b", worker), selected[1]),
		}
		for pb.Next() {
			var g *nodeGuard
			if mode == "NodeLatch" {
				g = l.acquire(selected...)
			} else {
				global.Lock()
			}
			for _, pod := range pods {
				// The directory is fully populated before RunParallel and is
				// read-only here. Its per-node account is protected by this mode's lock.
				a := &l.nodes[pod.Spec.NodeName].account
				a.info.AddPod(pod)
				a.pods[pod.UID] = pod
				a.assumed[pod.UID] = assumptionFor(pod)
				if err := a.info.RemovePod(klog.Background(), pod); err != nil {
					b.Error(err)
				}
				delete(a.pods, pod.UID)
				delete(a.assumed, pod.UID)
			}
			if g != nil {
				g.release()
			} else {
				global.Unlock()
			}
		}
	})
	b.StopTimer()
	for _, entry := range l.nodes {
		if len(entry.account.pods) != 16 || len(entry.account.assumed) != 0 || len(entry.account.info.Pods) != 16 {
			b.Fatal("prototype did not restore baseline accounting")
		}
	}
}

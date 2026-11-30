package resourcecache

import (
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"batchscheduler/src/group"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// BenchmarkCacheLockWorkload measures the real cache methods, not empty lock loops.
// One scheduler takes a snapshot and assumes eight Pods per Unit. Four workers
// send successful bindings to the Pod event worker for three quarters of Units
// and Forget the rest. Successful Pods are removed after confirmation to model
// short jobs and keep cache size bounded.
// Separate Pod/Node event workers model the two informer listeners.
// There is no API latency or Filter/Score/Plan computation: this deliberately
// stresses cache access at saturation, rather than claiming end-to-end throughput.
func BenchmarkCacheLockWorkload(b *testing.B) {
	for _, size := range []struct {
		name               string
		nodes, podsPerNode int
	}{{"32nodes_512pods", 32, 16}, {"128nodes_4096pods", 128, 32}} {
		for _, load := range []struct {
			name                 string
			podEvents, nodeEvery int
		}{{"binding_only", 0, 0}, {"events8", 8, 16}, {"events64", 64, 2}} {
			b.Run(size.name+"/"+load.name, func(b *testing.B) {
				benchmarkCacheLock(b, size.nodes, size.podsPerNode, load.podEvents, load.nodeEvery)
			})
		}
	}
}

func benchmarkCacheLock(b *testing.B, nodeCount, podsPerNode, podEvents, nodeEvery int) {
	c := New()
	nodes := make([]*corev1.Node, nodeCount)
	var baseline []*corev1.Pod
	for n := range nodes {
		nodes[n] = &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", n), UID: types.UID(fmt.Sprintf("node-%d", n))},
			Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1000"), corev1.ResourceMemory: resource.MustParse("1Ti"), corev1.ResourcePods: resource.MustParse("100000"),
			}}}
		c.UpdateNode(nodes[n])
		for p := range podsPerNode {
			pod := benchmarkCachePod(fmt.Sprintf("existing-%d-%d", n, p), nodes[n].Name)
			baseline = append(baseline, pod)
			if err := c.UpdatePod(pod); err != nil {
				b.Fatal(err)
			}
		}
	}
	// Bound channels model bounded pending work, so neither lock variant can win
	// by allowing an arbitrarily large unprocessed event queue to accumulate.
	bindings := make(chan []Assumption, 16)
	podUpdates := make(chan benchmarkPodEvent, 16)
	nodeUpdates := make(chan int, 16)
	errors := make(chan error, 1)
	fail := func(err error) {
		if err != nil {
			select {
			case errors <- err:
			default:
			}
		}
	}
	var bindingWorkers, informerWorkers sync.WaitGroup
	for range 4 {
		bindingWorkers.Add(1)
		go func() {
			defer bindingWorkers.Done()
			for batch := range bindings {
				refs := make([]workqueue.PodRef, len(batch))
				for i, a := range batch {
					refs[i] = workqueue.PodRef{Name: a.Pod.Name, UID: a.Pod.UID}
				}
				if batch[0].ActionID == "forget" {
					fail(c.Forget(batch[0].Unit, batch[0].ActionID, refs))
					continue
				}
				// A successful Bind returns through the Pod informer listener,
				// rather than making every binding worker a Pod cache writer.
				podUpdates <- benchmarkPodEvent{bound: batch}
			}
		}()
	}
	informerWorkers.Add(2)
	go func() {
		defer informerWorkers.Done()
		for update := range podUpdates {
			if update.bound != nil {
				for _, a := range update.bound {
					fail(c.UpdatePod(a.Pod))
				}
				for _, a := range update.bound {
					fail(c.RemovePod(a.Pod))
				}
				continue
			}
			unit := update.unit
			for event := range podEvents {
				pod := baseline[(unit*podEvents+event)%len(baseline)].DeepCopy()
				pod.Status.Phase = corev1.PodRunning
				pod.Status.Message = fmt.Sprintf("event-%d-%d", unit, event)
				fail(c.UpdatePod(pod))
			}
		}
	}()
	go func() {
		defer informerWorkers.Done()
		for unit := range nodeUpdates {
			node := nodes[unit%len(nodes)].DeepCopy()
			node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue,
				LastHeartbeatTime: metav1.Unix(int64(unit), 0)}}
			c.UpdateNode(node)
		}
	}()
	var finishOnce sync.Once
	finish := func() {
		finishOnce.Do(func() {
			close(bindings)
			bindingWorkers.Wait()
			close(podUpdates)
			close(nodeUpdates)
			informerWorkers.Wait()
		})
	}
	defer finish()

	snapshots, assumptions := make([]int64, b.N), make([]int64, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	started := time.Now()
	for unit := range b.N {
		t := time.Now()
		view := c.Snapshot()
		snapshots[unit] = time.Since(t).Nanoseconds()
		if len(view.Nodes) != nodeCount {
			b.Fatal("snapshot lost nodes")
		}
		// This is plan preparation outside the resource lock; the actual search
		// is intentionally omitted so it cannot hide cache synchronization costs.
		batch := make([]Assumption, 8)
		key := workqueue.UnitKey{Group: group.Key{Namespace: "bench", Name: "job", UID: "job"}, ID: fmt.Sprintf("unit-%d", unit)}
		action := "bound"
		if unit%4 == 0 {
			action = "forget"
		}
		for member := range batch {
			batch[member] = Assumption{Unit: key, ActionID: action,
				Pod: benchmarkCachePod(fmt.Sprintf("new-%d-%d", unit, member), nodes[(unit+member)%nodeCount].Name)}
		}
		t = time.Now()
		if err := c.Assume(batch); err != nil {
			b.Fatal(err)
		}
		assumptions[unit] = time.Since(t).Nanoseconds()
		bindings <- batch
		if podEvents > 0 {
			podUpdates <- benchmarkPodEvent{unit: unit}
		}
		if nodeEvery > 0 && unit%nodeEvery == 0 {
			nodeUpdates <- unit
		}
	}
	finish() // Include completion of all submitted work in throughput.
	elapsed := time.Since(started)
	b.StopTimer()
	select {
	case err := <-errors:
		b.Fatal(err)
	default:
	}
	final := c.Snapshot()
	var totalPods int
	for _, node := range final.Nodes {
		totalPods += len(node.GetPods())
	}
	if totalPods != len(baseline) || len(final.BoundPods) != len(baseline) {
		b.Fatal("work did not drain cleanly")
	}
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "units/s")
	b.ReportMetric(float64(podEvents), "pod-events/unit")
	for _, sample := range []struct {
		name   string
		values []int64
	}{{"snapshot", snapshots}, {"assume", assumptions}} {
		var total int64
		for _, duration := range sample.values {
			total += duration
		}
		b.ReportMetric(float64(total)/float64(len(sample.values))/1000, sample.name+"-avg-us")
		slices.Sort(sample.values)
		for _, q := range []int{50, 95, 99} {
			b.ReportMetric(float64(sample.values[(len(sample.values)-1)*q/100])/1000, fmt.Sprintf("%s-p%d-us", sample.name, q))
		}
	}
}

type benchmarkPodEvent struct {
	bound []Assumption
	unit  int
}

func benchmarkCachePod(name, node string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "bench", Name: name, UID: types.UID(name)},
		Spec: corev1.PodSpec{NodeName: node, Containers: []corev1.Container{{Name: "worker",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi"),
			}},
		}}}}
}

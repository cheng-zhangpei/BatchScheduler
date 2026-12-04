package steps

import (
	"context"
	"fmt"
	"testing"

	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/group"
	"batchscheduler/src/scheduler/resourcecache"
	"batchscheduler/src/staging"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// 第一个成员可以去五个节点，其他四个各自需要前四个节点。
// 默认主列表宽度为四，必须保住第五个位置才能拿到一份可暂占的完整计划。
func TestDefaultRunnerPlansAndAssumesReservePlacement(t *testing.T) {
	ctx := context.Background()
	key := group.Key{Namespace: "work", Name: "job", UID: "group"}
	view := &group.View{Group: &scheduling.PodGroup{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, UID: key.UID}}}
	cache := resourcecache.New()
	a := &Attempt{Request: staging.Execution{ActionID: "run", Unit: workqueue.UnitKey{Group: key, ID: "batch"}, Mode: workqueue.AllTogether}}
	for i := range 5 {
		name := fmt.Sprintf("n%d", i)
		cache.UpdateNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"slot": name}}, Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourcePods: resource.MustParse("1")},
		}})
		pod := filterPod(fmt.Sprintf("p%d", i))
		pod.Spec.Containers = []corev1.Container{{Name: "worker", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}}}
		if i > 0 {
			pod.Spec.NodeSelector = map[string]string{"slot": fmt.Sprintf("n%d", i-1)}
		}
		view.Members = append(view.Members, group.PodView{Group: key, Pod: pod})
		a.Request.Members = append(a.Request.Members, workqueue.PodRef{Name: pod.Name, UID: pod.UID})
	}
	runner := NewRunner(contextTestViews{view}, cache)
	candidates, err := runner.Filter(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	input, err := runner.Score(ctx, a, candidates)
	if err != nil {
		t.Fatal(err)
	}
	first := a.Request.Members[0]
	if scores := input.PodScores[first]; len(scores) != 5 || scores[4].Node != "n4" {
		t.Fatalf("期望 n4 是首个成员的第五个位置，得到 %v", scores)
	}
	plan, err := runner.PlanGroup(ctx, a, input)
	if err != nil || plan.Placements[first] != "n4" {
		t.Fatalf("候补放置没有交给执行线: %+v, %v", plan, err)
	}
	a.Plan = plan.Placements
	if err := runner.Assume(ctx, a); err != nil || len(a.AssumedMembers) != 5 {
		t.Fatalf("整组计划未完成暂占: %v, %v", a.AssumedMembers, err)
	}
}

package communication

import (
	"context"
	"errors"
	"testing"

	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestAdaptiveBeamRecoversOnlyFeasiblePlacement(t *testing.T) {
	input := placementInput(t, 3, 3)
	a, b, c := podRef(input.Pods[0]), podRef(input.Pods[1]), podRef(input.Pods[2])
	for _, pod := range input.Pods {
		pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("4")
	}
	input.PodScores[a] = []scheduler.NodeScore{{Node: "node-0", Score: 100}, {Node: "node-1", Score: 90}}
	input.PodScores[b] = []scheduler.NodeScore{{Node: "node-2", Score: 100}}
	input.PodScores[c] = []scheduler.NodeScore{{Node: "node-0", Score: 100}}

	p := AdaptiveBeam{Width: 1, MaxAttempts: 6}
	if _, err := p.Place(context.Background(), input); !errors.Is(err, planner.ErrSearchBudgetExhausted) {
		t.Fatalf("固定宽度丢掉唯一候选，应报告搜索受限：%v", err)
	}
	p.ReserveWidth, p.ReserveAttempts = 1, 2
	plans, err := p.Place(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if got := plans[0].Placements; len(got) != 3 || got[a] != "node-1" || got[c] != "node-0" {
		t.Fatalf("候补需要跨两层并给 C 留出 node-0：%v", got)
	}
	for _, node := range input.NodeInfos {
		if len(node.GetPods()) != 0 {
			t.Fatal("试放修改了输入资源账")
		}
	}

	p.ReserveAttempts = 1
	if _, err := p.Place(context.Background(), input); !errors.Is(err, planner.ErrSearchBudgetExhausted) {
		t.Fatalf("候补耗尽应报告搜索受限：%v", err)
	}
	p.ReserveAttempts, p.MaxAttempts = 2, 5
	if _, err := p.Place(context.Background(), input); !errors.Is(err, planner.ErrSearchBudgetExhausted) {
		t.Fatalf("失败的试放也应计入总预算：%v", err)
	}
}

func TestAdaptiveBeamPromotesBetterCommunication(t *testing.T) {
	input := placementInput(t, 4, 3)
	a, b, c := podRef(input.Pods[0]), podRef(input.Pods[1]), podRef(input.Pods[2])
	d := podRef(input.Pods[3])
	input.PodScores[a] = []scheduler.NodeScore{{Node: "node-0", Score: 100}, {Node: "node-1", Score: 90}}
	input.PodScores[b] = []scheduler.NodeScore{{Node: "node-2", Score: 100}}
	input.PodScores[c] = []scheduler.NodeScore{{Node: "node-1", Score: 100}}
	input.PodScores[d] = []scheduler.NodeScore{{Node: "node-0", Score: 100}}
	input.Placement = &scheduling.PlacementSpec{Communication: []scheduling.CommunicationLink{
		relation("AB", "worker-0", "worker-1", 10),
		relation("AC", "worker-0", "worker-2", 5),
	}}

	fixed := AdaptiveBeam{Width: 1, MaxAttempts: 6}
	without, err := fixed.Place(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	// 候补只有一次试放，必须在 AC 这层晋级，才有预算继续放 D。
	withReserve := AdaptiveBeam{Width: 1, ReserveWidth: 1, ReserveAttempts: 1, MaxAttempts: 6}
	with, err := withReserve.Place(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if without[0].Placements[a] != "node-0" || with[0].Placements[a] != "node-1" || with[0].Placements[d] != "node-0" ||
		with[0].Scores.Communication.Value <= without[0].Scores.Communication.Value {
		t.Fatalf("闭合 AC 链路时，候补应凭更好的组分晋级：固定=%+v 候补=%+v", without[0], with[0])
	}
}

func TestAdaptiveBeamRejectsHardConflictAndAllowsPartial(t *testing.T) {
	input := placementInput(t, 2, 1)
	for _, pod := range input.Pods {
		pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("4")
	}
	p := NewAdaptiveBeam()
	if _, err := p.Place(context.Background(), input); !errors.Is(err, planner.ErrNoFeasiblePlan) {
		t.Fatalf("没有遗漏分支，两成员不能放到同一节点：%v", err)
	}
	input.Mode = workqueue.AllowPartial
	plans, err := p.Place(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if len(plans[0].Placements) != 1 || len(plans[0].Unplaced) != 1 {
		t.Fatalf("Partial 应放一个成员，回送一个成员：%+v", plans[0])
	}
}

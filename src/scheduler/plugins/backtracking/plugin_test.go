package backtracking

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/scheduler/plugins/communication"
	"batchscheduler/src/scheduler/upstream"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

func fixture(pods, nodes, capacity int) scheduler.GroupScoreInput {
	in := scheduler.GroupScoreInput{Mode: workqueue.AllTogether, NodeInfos: make(map[string]fwk.NodeInfo), PodScores: make(map[workqueue.PodRef][]scheduler.NodeScore)}
	for i := range nodes {
		name := fmt.Sprintf("n%d", i)
		info := framework.NewNodeInfo()
		info.SetNode(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{scheduling.GroupName + "/rack": "r", corev1.LabelTopologyZone: "z"}}, Status: corev1.NodeStatus{Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(fmt.Sprint(capacity)), corev1.ResourcePods: resource.MustParse("100")}}})
		in.NodeInfos[name] = info
	}
	for i := range pods {
		id := fmt.Sprintf("p%d", i)
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: id, Namespace: "test", UID: types.UID(id), Labels: map[string]string{scheduling.MemberIDLabel: id}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}}}}}
		in.Pods = append(in.Pods, pod)
		for n := range nodes {
			in.PodScores[ref(pod)] = append(in.PodScores[ref(pod)], scheduler.NodeScore{Node: fmt.Sprintf("n%d", n), Score: int64(100 - n)})
		}
	}
	return in
}
func ref(p *corev1.Pod) workqueue.PodRef { return workqueue.PodRef{Name: p.Name, UID: p.UID} }
func rule(name, from, to string, priority, weight int32) scheduling.CommunicationLink {
	return scheduling.CommunicationLink{Name: name, From: from, To: to, Priority: priority, Weight: weight, PreferredLevel: scheduling.TopologyNode}
}

func TestFindsSixthPlacementDiscardedByBeam(t *testing.T) {
	in := fixture(6, 6, 1)
	for i := 1; i < 6; i++ {
		in.PodScores[ref(in.Pods[i])] = []scheduler.NodeScore{{Node: fmt.Sprintf("n%d", i-1), Score: 100}}
	}
	old := communication.New()
	old.MaxPlans = 5
	if _, err := old.Place(context.Background(), in); !errors.Is(err, planner.ErrNoFeasiblePlan) {
		t.Fatalf("反例应使旧算法丢失唯一解，得到 %v", err)
	}
	p := New()
	p.MaxPlans = 1
	plans, err := p.Place(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if plans[0].Placements[ref(in.Pods[0])] != "n5" || len(plans[0].Placements) != 6 {
		t.Fatal("没有找回第六个节点上的唯一完整解")
	}
	if len(in.NodeInfos["n5"].GetPods()) != 0 {
		t.Fatal("搜索修改了原始资源快照")
	}
}

func TestBudgetIsDifferentFromInfeasibility(t *testing.T) {
	in := fixture(1, 2, 1)
	p := New()
	p.MaxStates = 1
	if _, err := p.Place(context.Background(), in); !errors.Is(err, ErrSearchBudgetExhausted) || errors.Is(err, planner.ErrNoFeasiblePlan) {
		t.Fatalf("预算耗尽误报无解: %v", err)
	}
	p.MaxStates = 2
	plans, err := p.Place(context.Background(), in)
	if err != nil || len(plans) == 0 || !strings.Contains(strings.Join(plans[0].Notes, " "), "预算耗尽") {
		t.Fatalf("已有解时应返回并标记未穷尽: %v %+v", err, plans)
	}
	in = fixture(2, 1, 1)
	p = New()
	if _, err := p.Place(context.Background(), in); !errors.Is(err, planner.ErrNoFeasiblePlan) {
		t.Fatalf("累计资源不足应无解: %v", err)
	}
}

func TestPriorityProtectsImportantLinkBeforeWeightedScore(t *testing.T) {
	in := fixture(3, 2, 2)
	in.Placement = &scheduling.PlacementSpec{Communication: []scheduling.CommunicationLink{rule("bc", "p1", "p2", 1, 10000), rule("ab", "p0", "p1", 10, 1)}}
	p := New()
	p.MaxPlans = 1
	plans, err := p.Place(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	best := plans[0]
	a, b, c := ref(in.Pods[0]), ref(in.Pods[1]), ref(in.Pods[2])
	if best.Placements[a] != best.Placements[b] || best.Placements[b] == best.Placements[c] {
		t.Fatal("高权重的低优先级链路压过了高优先级链路")
	}
	if best.Communication[0].Rule.Name != "ab" || best.Communication[1].ActualLevel != scheduling.TopologyRack {
		t.Fatal("关系顺序或机架靠近等级不正确")
	}
}

func TestPartialChoosesMoreMembersDespiteNegativePodScores(t *testing.T) {
	in := fixture(3, 1, 2)
	in.Mode = workqueue.AllowPartial
	in.Pods[0].Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
	for i := range in.Pods {
		score := int64(-100)
		if i == 0 {
			score = 1000
		}
		in.PodScores[ref(in.Pods[i])][0].Score = score
	}
	p := New()
	p.MaxPlans = 1
	plans, err := p.Place(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	best := plans[0]
	if len(best.Placements) != 2 || len(best.Unplaced) != 1 || best.Unplaced[0].Pod != ref(in.Pods[0]) {
		t.Fatalf("应允许跳过大成员，多接纳两个小成员: %+v", best)
	}
	if _, err := (&planner.Planner{Placement: p}).Plan(context.Background(), in); err != nil {
		t.Fatal(err)
	}
}

func TestHostPortCancellationAndTopK(t *testing.T) {
	in := fixture(2, 1, 4)
	for _, p := range in.Pods {
		p.Spec.Containers[0].Ports = []corev1.ContainerPort{{Protocol: corev1.ProtocolTCP, HostPort: 8080}}
	}
	if _, err := New().Place(context.Background(), in); !errors.Is(err, planner.ErrNoFeasiblePlan) {
		t.Fatalf("忽略累计 HostPort: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := New().Place(ctx, in); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	in = fixture(2, 3, 3)
	p := New()
	p.MaxPlans = 2
	plans, err := p.Place(context.Background(), in)
	if err != nil || len(plans) != 2 || len(plans[0].Placements) != 2 {
		t.Fatalf("top K 应只限制终局方案: %v %+v", err, plans)
	}
}

// 小规模穷举不做 MRV 和上界剪枝，用所有完整赋值独立核对有界搜索选出的 top-1。
func TestTopOneMatchesExhaustiveOracle(t *testing.T) {
	for _, partial := range []bool{false, true} {
		for seed := range 16 {
			in := fixture(3, 2, 2)
			in.Placement = &scheduling.PlacementSpec{Communication: []scheduling.CommunicationLink{rule("ab", "p0", "p1", int32(seed%2), 3), rule("bc", "p1", "p2", int32((seed+1)%2), 1)}}
			if partial {
				in.Mode = workqueue.AllowPartial
				in.Placement = nil
				in.Pods[0].Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
			}
			for i, pod := range in.Pods {
				for j := range in.PodScores[ref(pod)] {
					in.PodScores[ref(pod)][j].Score = int64((seed*7+i*3+j*11)%23 - 12)
				}
			}
			p := New()
			p.MaxPlans = 1
			s, err := p.prepare(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			var enumerate func(int)
			enumerate = func(i int) {
				if i == len(s.members) {
					s.keepPlan()
					return
				}
				m := s.members[i]
				for _, node := range m.candidates {
					old := s.nodes[node.Node]
					if !upstream.FitsForPlacement(m.pod, old) {
						continue
					}
					copy := old.Snapshot()
					copy.AddPodInfo(m.info)
					s.nodes[node.Node] = copy
					s.assigned[m.ref] = node.Node
					s.podScore += node.Score
					enumerate(i + 1)
					s.podScore -= node.Score
					delete(s.assigned, m.ref)
					s.nodes[node.Node] = old
				}
				if partial {
					enumerate(i + 1)
				}
			}
			enumerate(0)
			plans, err := p.Place(context.Background(), in)
			if err != nil {
				t.Fatal(err)
			}
			if compareQuality(s.quality(plans[0]), s.quality(s.plans[0])) != 0 {
				t.Fatalf("seed=%d：剪枝丢失最优评分", seed)
			}
		}
	}
}

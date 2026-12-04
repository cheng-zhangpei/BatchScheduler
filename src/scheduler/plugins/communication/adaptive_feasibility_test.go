package communication

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestAdaptiveBeamFeasibilityMatrix(t *testing.T) {
	const cases = 128
	// 所有配置共用同一批输入。试放上限按节点选择计数，可以直接对照窄 Beam、宽 Beam 和候补。
	random := rand.New(rand.NewSource(20261204))
	type example struct {
		input    scheduler.GroupScoreInput
		feasible bool
	}
	samples := make([]example, 0, cases)
	feasibleCount := 0
	for range cases {
		nodeCount, podCount := 3+random.Intn(3), 3+random.Intn(5)
		input := placementInput(t, podCount, nodeCount)
		for _, pod := range input.Pods {
			pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.NewQuantity(int64(1+random.Intn(4)), resource.DecimalSI).DeepCopy()
			ref := podRef(pod)
			input.PodScores[ref] = nil
			options := random.Perm(nodeCount)[:1+random.Intn(nodeCount)]
			for rank, node := range options {
				input.PodScores[ref] = append(input.PodScores[ref], scheduler.NodeScore{Node: fmt.Sprintf("node-%d", node), Score: int64(100 - rank)})
			}
		}
		feasible := hasCPUPlacement(input, 0, make(map[string]int64))
		samples = append(samples, example{input: input, feasible: feasible})
		if feasible {
			feasibleCount++
		}
	}
	if feasibleCount == 0 || feasibleCount == cases {
		t.Fatal("样本需要同时包含可行和不可行输入")
	}
	t.Logf("穷举确认 %d/%d 可行，其余 %d 无解", feasibleCount, cases, cases-feasibleCount)

	for _, budget := range []int{16, 64, 256} {
		results := make(map[string][]bool)
		for _, strategy := range []struct {
			name  string
			width int
			spare int
		}{{"fixed-1", 1, 0}, {"fixed-3", 3, 0}, {"reserve-1+2", 1, 2}} {
			t.Run(fmt.Sprintf("%d/%s", budget, strategy.name), func(t *testing.T) {
				search := AdaptiveBeam{Width: strategy.width, ReserveWidth: strategy.spare, ReserveAttempts: 10, MaxAttempts: budget}
				solved := make([]bool, len(samples))
				results[strategy.name] = solved
				var found, missed, unknownInfeasible, provenInfeasible int
				for i, sample := range samples {
					plans, err := search.Place(context.Background(), sample.input)
					switch {
					case err == nil:
						if !sample.feasible || len(plans) == 0 {
							t.Fatalf("样本 %d 返回了不可能存在的方案：%v", i, plans)
						}
						for _, plan := range plans {
							if !validCPUPlacement(sample.input, plan.Placements) {
								t.Fatalf("样本 %d 的方案不符合候选节点或容量限制：%v", i, plan.Placements)
							}
						}
						solved[i] = true
						found++
					case errors.Is(err, planner.ErrSearchBudgetExhausted):
						if sample.feasible {
							missed++
						} else {
							unknownInfeasible++
						}
					case errors.Is(err, planner.ErrNoFeasiblePlan):
						if sample.feasible {
							t.Fatalf("样本 %d 存在可行解，搜索却报告无解", i)
						}
						provenInfeasible++
					default:
						t.Fatalf("样本 %d 返回未知错误：%v", i, err)
					}
				}
				t.Logf("找到 %d/%d，漏解 %d，无解样本中未判定 %d、已判定 %d",
					found, feasibleCount, missed, unknownInfeasible, provenInfeasible)
			})
		}
		var onlyFixed, onlyReserve int
		for i, fixed := range results["fixed-3"] {
			reserve := results["reserve-1+2"][i]
			switch {
			case fixed && !reserve:
				onlyFixed++
			case reserve && !fixed:
				onlyReserve++
			}
		}
		t.Logf("预算 %d 的逐例对照：仅宽 Beam 找到 %d，仅候补找到 %d", budget, onlyFixed, onlyReserve)
	}
}

// hasCPUPlacement 直接枚举合法的 Pod → Node 映射，用整数累计 CPU，不经过 Beam 的排名和剪枝。
func hasCPUPlacement(input scheduler.GroupScoreInput, member int, used map[string]int64) bool {
	if member == len(input.Pods) {
		return true
	}
	pod := input.Pods[member]
	request := pod.Spec.Containers[0].Resources.Requests.Cpu().Value()
	for _, candidate := range input.PodScores[podRef(pod)] {
		node := candidate.Node
		capacity := input.NodeInfos[node].Node().Status.Allocatable.Cpu().Value()
		if used[node]+request <= capacity {
			used[node] += request
			found := hasCPUPlacement(input, member+1, used)
			used[node] -= request
			if found {
				return true
			}
		}
	}
	return false
}

func validCPUPlacement(input scheduler.GroupScoreInput, positions map[workqueue.PodRef]string) bool {
	if len(positions) != len(input.Pods) {
		return false
	}
	used := make(map[string]int64)
	for _, pod := range input.Pods {
		ref := podRef(pod)
		node := positions[ref]
		allowed := false
		for _, candidate := range input.PodScores[ref] {
			if candidate.Node == node {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
		used[node] += pod.Spec.Containers[0].Resources.Requests.Cpu().Value()
		if used[node] > input.NodeInfos[node].Node().Status.Allocatable.Cpu().Value() {
			return false
		}
	}
	return true
}

package communication

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"testing"

	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const qualitySamples = 192

var firstQualitySeed = flag.Int64("communication-first-seed", 20261205, "通信图首批种子")
var qualityBatches = flag.Int("communication-batches", 1, "连续独立种子的批数，每批 192 组")

// 通信图一半是链式，一半是星形；较大的组再加一条跨成员的链路。
func communicationSamples(t testing.TB) []scheduler.GroupScoreInput {
	if *qualityBatches < 1 {
		t.Fatal("通信图批数必须为正")
	}
	var inputs []scheduler.GroupScoreInput
	for i := range *qualityBatches {
		inputs = append(inputs, communicationSampleBatch(t, *firstQualitySeed+int64(i))...)
	}
	return inputs
}

func communicationSampleBatch(t testing.TB, seed int64) []scheduler.GroupScoreInput {
	random := rand.New(rand.NewSource(seed))
	batch := make([]scheduler.GroupScoreInput, 0, qualitySamples)
	for id := range qualitySamples {
		nodes, pods := 4+random.Intn(5), 4+random.Intn(5)
		input := placementInput(t, pods, nodes)
		for n := range nodes {
			node := input.NodeInfos[fmt.Sprintf("node-%d", n)].Node()
			node.Labels[scheduling.GroupName+"/rack"] = fmt.Sprintf("rack-%d", n/2)
			node.Labels[corev1.LabelTopologyZone] = fmt.Sprintf("zone-%d", n/4)
		}
		for _, pod := range input.Pods {
			demand := int64(1 + random.Intn(3))
			pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = *resource.NewQuantity(demand, resource.DecimalSI)
			options := random.Perm(nodes)[:2+random.Intn(nodes-1)]
			ref := podRef(pod)
			input.PodScores[ref] = nil
			for rank, n := range options {
				input.PodScores[ref] = append(input.PodScores[ref], scheduler.NodeScore{Node: fmt.Sprintf("node-%d", n), Score: int64(100 - rank)})
			}
		}
		input.Placement = &scheduling.PlacementSpec{}
		addLink := func(from, to int) {
			link := relation(fmt.Sprintf("link-%d-%d", from, to), fmt.Sprintf("worker-%d", from), fmt.Sprintf("worker-%d", to), int32(1+random.Intn(4)))
			link.Weight = int32(1 + random.Intn(4))
			link.PreferredLevel = proximityLevels[random.Intn(3)]
			input.Placement.Communication = append(input.Placement.Communication, link)
		}
		for to := 1; to < pods; to++ {
			from := to - 1
			if id%2 == 0 {
				from = 0
			}
			addLink(from, to)
		}
		if pods >= 5 {
			addLink(1, pods-1)
		}
		batch = append(batch, input)
	}
	return batch
}

var qualityStrategies = []struct {
	name    string
	width   int
	reserve int
}{
	{"fixed-4", 4, 0},
	{"fixed-8", 8, 0},
	{"reserve-4+4", 4, 4},
}

func TestCommunicationSearchQuality(t *testing.T) {
	inputs := communicationSamples(t)
	feasible := make([]bool, len(inputs))
	var feasibleCount int
	for i, input := range inputs {
		feasible[i] = hasCPUPlacement(input, 0, make(map[string]int64))
		if feasible[i] {
			feasibleCount++
		}
	}
	t.Logf("通信图样本 %d，穷举确认 %d 可行", len(inputs), feasibleCount)
	for _, budget := range []int{48, 128, 512} {
		t.Run(fmt.Sprintf("budget-%d", budget), func(t *testing.T) {
			results := make([][]*planner.CandidatePlan, len(qualityStrategies))
			seedAttempts := make([][]int, len(qualityStrategies))
			for j, strategy := range qualityStrategies {
				p := AdaptiveBeam{Width: strategy.width, ReserveWidth: strategy.reserve, ReserveAttempts: 10, MaxAttempts: budget}
				results[j] = make([]*planner.CandidatePlan, len(inputs))
				seedAttempts[j] = make([]int, *qualityBatches)
				found, attempts := 0, 0
				for i, input := range inputs {
					search := newBeamSearch(&p, input)
					plans, err := search.place(context.Background())
					attempts += search.attempts
					seedAttempts[j][i/qualitySamples] += search.attempts
					switch {
					case err == nil:
						if !feasible[i] || len(plans) == 0 || !validCPUPlacement(input, plans[0].Placements) {
							t.Fatalf("%s 样本 %d 返回了不可行方案", strategy.name, i)
						}
						results[j][i] = &plans[0]
						found++
					case errors.Is(err, planner.ErrNoFeasiblePlan):
						if feasible[i] {
							t.Fatalf("%s 样本 %d 存在完整解却返回无解", strategy.name, i)
						}
					case !errors.Is(err, planner.ErrSearchBudgetExhausted):
						t.Fatalf("%s 样本 %d: %v", strategy.name, i, err)
					}
				}
				t.Logf("%s 完整方案 %d/%d，实际试放 %.2f 次/组（含无解样本）", strategy.name, found, feasibleCount, float64(attempts)/float64(len(inputs)))
			}
			for j := 0; j < len(results)-1; j++ {
				compareCommunicationResults(t, qualityStrategies[j].name, results[j], results[len(results)-1])
			}
			if *qualityBatches > 1 {
				for i := range *qualityBatches {
					base, reserve := seedAttempts[1][i], seedAttempts[2][i]
					t.Logf("种子 %d 相对 fixed-8 节省试放 %.2f%%", *firstQualitySeed+int64(i), 100*float64(base-reserve)/float64(base))
				}
			}
		})
	}
}

// 对每个基线，通信分只比较双方都完成的同一批组，找解率单独统计。
func compareCommunicationResults(t *testing.T, name string, base, reserve []*planner.CandidatePlan) {
	var paired, higher, lower, onlyBase, onlyReserve int
	var baseScore, reserveScore, maxScore int64
	for i, left := range base {
		right := reserve[i]
		switch {
		case left != nil && right == nil:
			onlyBase++
		case left == nil && right != nil:
			onlyReserve++
		case left != nil && right != nil:
			paired++
			baseScore += left.Scores.Communication.Value
			reserveScore += right.Scores.Communication.Value
			for _, link := range left.Communication {
				maxScore += 3 * int64(link.Rule.Weight)
			}
			l, r := rankedPlan(left), rankedPlan(right)
			if betterTrial(r, l) {
				higher++
			} else if betterTrial(l, r) {
				lower++
			}
		}
	}
	if paired == 0 {
		t.Fatal("没有可供配对的结果")
	}
	t.Logf("候补对 %s：共同完成 %d，通信分合计 %d → %d，归一化 %.2f%% → %.2f%%，按规划排序更好/更差/同分 %d/%d/%d，仅基线/仅候补找到 %d/%d",
		name, paired, baseScore, reserveScore, 100*float64(baseScore)/float64(maxScore), 100*float64(reserveScore)/float64(maxScore),
		higher, lower, paired-higher-lower, onlyBase, onlyReserve)
}

func rankedPlan(plan *planner.CandidatePlan) *trial {
	result := &trial{plan: *plan}
	for _, link := range plan.Communication {
		result.degradation = append(result.degradation, max(0, levelRank(link.ActualLevel)-levelRank(link.Rule.PreferredLevel)))
	}
	return result
}

func BenchmarkCommunicationSearch(b *testing.B) {
	inputs := communicationSamples(b)
	for _, budget := range []int{128, 512} {
		for _, strategy := range qualityStrategies {
			b.Run(fmt.Sprintf("%d/%s", budget, strategy.name), func(b *testing.B) {
				p := AdaptiveBeam{Width: strategy.width, ReserveWidth: strategy.reserve, ReserveAttempts: 10, MaxAttempts: budget}
				ctx := context.Background()
				attempts := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					search := newBeamSearch(&p, inputs[i%len(inputs)])
					_, err := search.place(ctx)
					if err != nil && !errors.Is(err, planner.ErrSearchBudgetExhausted) && !errors.Is(err, planner.ErrNoFeasiblePlan) {
						b.Fatal(err)
					}
					attempts += search.attempts
				}
				b.StopTimer()
				b.ReportMetric(float64(attempts)/float64(b.N), "attempts/op")
			})
		}
	}
}

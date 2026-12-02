package backtracking

import (
	"fmt"
	"maps"
	"slices"

	"batchscheduler/src/group"
	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/scheduler/upstream"
	"batchscheduler/src/workqueue"
)

// visit 一次决定一个成员的位置。某条分支失败后回到上一个位置继续试，
// 不会因为当前排在第 K 名以后就删除这条尚未走完的分支。
func (s *search) visit(depth int) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.states >= s.plugin.MaxStates {
		s.exhausted = true
		return nil
	}
	s.states++
	if depth == len(s.members) {
		s.keepPlan()
		return nil
	}
	domains, chosen, err := s.domains()
	if err != nil {
		return err
	}
	if !s.partial && len(domains[chosen]) == 0 {
		return nil
	}
	if s.cannotImprove(domains) {
		return nil
	}
	m := s.members[chosen]
	s.decided[chosen] = true
	defer func() { s.decided[chosen] = false }()
	// 当前已连接的通信关系先比较，再看 Pod 分；这些只影响访问次序，不删除位置。
	choices := slices.Clone(domains[chosen])
	slices.SortStableFunc(choices, func(a, b scheduler.NodeScore) int {
		s.assigned[m.ref] = a.Node
		av := s.optimistic()
		s.assigned[m.ref] = b.Node
		bv := s.optimistic()
		delete(s.assigned, m.ref)
		if c := compareQuality(av, bv); c != 0 {
			return c
		}
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		if a.Node < b.Node {
			return -1
		}
		if a.Node > b.Node {
			return 1
		}
		return 0
	})
	for _, node := range choices {
		if s.exhausted {
			break
		}
		old := s.nodes[node.Node]
		copy := old.Snapshot()
		copy.AddPodInfo(m.info)
		s.nodes[node.Node] = copy
		s.assigned[m.ref] = node.Node
		s.podScore += node.Score
		err := s.visit(depth + 1)
		s.nodes[node.Node] = old
		delete(s.assigned, m.ref)
		s.podScore -= node.Score
		if err != nil {
			return err
		}
	}
	// Partial 可主动留下成员，才能比较“让这个成员占住资源”和“给其他成员腾位置”。
	// 不能只在当前成员完全放不下时才跳过，否则可能错过接纳人数更多的方案。
	if s.partial && !s.exhausted {
		return s.visit(depth + 1)
	}
	return nil
}

// domains 按本分支的累计占用重算剩余可行位置，选位置最少的成员先处理。
// 全量模式发现零位置即意味着这个部分方案无法补齐，可直接剪枝。
func (s *search) domains() (map[int][]scheduler.NodeScore, int, error) {
	domains := make(map[int][]scheduler.NodeScore)
	chosen := -1
	for i, m := range s.members {
		if s.decided[i] {
			continue
		}
		for _, node := range m.candidates {
			if err := s.ctx.Err(); err != nil {
				return nil, 0, err
			}
			if upstream.FitsForPlacement(m.pod, s.nodes[node.Node]) {
				domains[i] = append(domains[i], node)
			}
		}
		if chosen < 0 || len(domains[i]) < len(domains[chosen]) {
			chosen = i
		}
	}
	return domains, chosen, nil
}

// cannotImprove 只在终局候选已满时比较乐观上界。
// 未放成员都算作可以接纳，未闭合链路都算零降级、最高通信分，
// Pod 则各自取当前可行节点的最高分；这样的估计只会过于乐观。
func (s *search) cannotImprove(domains map[int][]scheduler.NodeScore) bool {
	if len(s.plans) < s.plugin.MaxPlans {
		return false
	}
	bound := s.optimistic()
	bound.count = len(s.assigned)
	for _, choices := range domains {
		if len(choices) > 0 {
			bound.count++
			best := choices[0].Score
			for _, n := range choices {
				best = max(best, n.Score)
			}
			bound.pod += best
		}
	}
	return compareQuality(bound, s.quality(s.plans[len(s.plans)-1])) > 0
}

func (s *search) keepPlan() {
	if len(s.assigned) == 0 {
		return
	}
	plan := planner.CandidatePlan{Placements: maps.Clone(s.assigned), Scores: planner.PlanScores{Pod: planner.Score{Value: s.podScore, Message: "所选节点的 Pod 基础分之和"}}}
	for _, m := range s.members {
		if plan.Placements[m.ref] == "" {
			plan.Unplaced = append(plan.Unplaced, planner.UnplacedMember{Pod: m.ref, Failure: group.FailureInfo{Reason: workqueue.ReasonUnschedulable, Message: "当前候选未安排该成员，后续可继续尝试"}})
		}
	}
	for _, l := range s.links {
		level := s.level(plan.Placements[s.members[l.from].ref], plan.Placements[s.members[l.to].ref])
		plan.Communication = append(plan.Communication, planner.CommunicationResult{Rule: l.rule, ActualLevel: level})
		plan.Scores.Communication.Value += int64(3-rank(level)) * int64(l.rule.Weight)
		plan.Notes = append(plan.Notes, fmt.Sprintf("链路 %s：期望 %s，实际 %s", l.rule.Name, l.rule.PreferredLevel, level))
	}
	plan.Scores.Communication.Message = "各关系权重 × 靠近分之和：Node=3、Rack=2、Zone=1、Cluster=0"
	s.plans = append(s.plans, plan)
	slices.SortStableFunc(s.plans, func(a, b planner.CandidatePlan) int { return compareQuality(s.quality(a), s.quality(b)) })
	if len(s.plans) > s.plugin.MaxPlans {
		s.plans = s.plans[:s.plugin.MaxPlans]
	}
}

package backtracking

import (
	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/scheduler/planner"
)

type quality struct {
	count              int
	degradation        []int
	communication, pod int64
}

// compareQuality 返回负数表示 a 更好。Partial 先尽量多接纳成员，
// 再按高优先级链路的降级、总通信分、Pod 基础分依次比较。
func compareQuality(a, b quality) int {
	if a.count > b.count {
		return -1
	}
	if a.count < b.count {
		return 1
	}
	for i := range a.degradation {
		if a.degradation[i] < b.degradation[i] {
			return -1
		}
		if a.degradation[i] > b.degradation[i] {
			return 1
		}
	}
	if a.communication > b.communication {
		return -1
	}
	if a.communication < b.communication {
		return 1
	}
	if a.pod > b.pod {
		return -1
	}
	if a.pod < b.pod {
		return 1
	}
	return 0
}

func (s *search) quality(p planner.CandidatePlan) quality {
	q := quality{count: len(p.Placements), pod: p.Scores.Pod.Value, communication: p.Scores.Communication.Value}
	for _, r := range p.Communication {
		q.degradation = append(q.degradation, max(0, rank(r.ActualLevel)-rank(r.Rule.PreferredLevel)))
	}
	return q
}

func (s *search) optimistic() quality {
	q := quality{count: len(s.members), pod: s.podScore}
	for _, l := range s.links {
		from, to := s.assigned[s.members[l.from].ref], s.assigned[s.members[l.to].ref]
		if from == "" || to == "" {
			q.degradation = append(q.degradation, 0)
			q.communication += 3 * int64(l.rule.Weight)
			continue
		}
		actual := rank(s.level(from, to))
		q.degradation = append(q.degradation, max(0, actual-rank(l.rule.PreferredLevel)))
		q.communication += int64(3-actual) * int64(l.rule.Weight)
	}
	return q
}

func rank(l scheduling.TopologyLevel) int {
	switch l {
	case scheduling.TopologyNode:
		return 0
	case scheduling.TopologyRack:
		return 1
	case scheduling.TopologyZone:
		return 2
	case scheduling.TopologyCluster:
		return 3
	}
	return -1
}

func (s *search) level(from, to string) scheduling.TopologyLevel {
	if from == to {
		return scheduling.TopologyNode
	}
	a, b := s.nodes[from].Node().Labels, s.nodes[to].Node().Labels
	if key := s.plugin.RackLabel; key != "" && a[key] != "" && a[key] == b[key] {
		return scheduling.TopologyRack
	}
	if key := s.plugin.ZoneLabel; key != "" && a[key] != "" && a[key] == b[key] {
		return scheduling.TopologyZone
	}
	return scheduling.TopologyCluster
}

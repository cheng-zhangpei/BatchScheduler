// Package backtracking 提供带预算的回溯组规划；它不替换 communication 中的有限候选搜索。
package backtracking

import (
	"context"
	"fmt"
	"slices"

	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/staging"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
)

var ErrSearchBudgetExhausted = planner.ErrSearchBudgetExhausted

type Plugin struct {
	MaxStates int // 搜索树访问的状态数上限，不是仅保留多少条部分分支；0 使用默认值。
	MaxPlans  int // 只限制最终交出的完整成员决策数量，不限制中途分支。
	RackLabel string
	ZoneLabel string
}

var _ planner.LinkPlacementPlugin = (*Plugin)(nil)

func New() *Plugin {
	return &Plugin{MaxStates: 50000, MaxPlans: 4, RackLabel: scheduling.GroupName + "/rack", ZoneLabel: corev1.LabelTopologyZone}
}

type member struct {
	pod        *corev1.Pod
	ref        workqueue.PodRef
	info       *framework.PodInfo
	candidates []scheduler.NodeScore
}
type link struct {
	rule     scheduling.CommunicationLink
	from, to int
}
type search struct {
	ctx       context.Context
	plugin    Plugin
	input     scheduler.GroupScoreInput
	members   []member
	links     []link
	nodes     map[string]fwk.NodeInfo
	assigned  map[workqueue.PodRef]string
	decided   []bool
	podScore  int64
	partial   bool
	states    int
	exhausted bool
	plans     []planner.CandidatePlan
}

// Place 先准备本轮的节点副本，再搜索，最后只输出终局方案。
// 原输入不会被试放改变；取消返回 ctx.Err，预算用完不等同于已经证明无解。
func (p *Plugin) Place(ctx context.Context, input scheduler.GroupScoreInput) ([]planner.CandidatePlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := p.prepare(ctx, input)
	if err != nil {
		return nil, err
	}
	if err := s.visit(0); err != nil {
		return nil, err
	}
	if len(s.plans) == 0 {
		if s.exhausted {
			return nil, fmt.Errorf("%w: 已访问 %d 个状态", ErrSearchBudgetExhausted, s.states)
		}
		return nil, planner.ErrNoFeasiblePlan
	}
	for i := range s.plans {
		status := "搜索已穷尽或由安全上界剪枝完成"
		if s.exhausted {
			status = "搜索预算耗尽，返回目前找到的候选；未证明全局最优"
		}
		s.plans[i].Notes = append(s.plans[i].Notes, fmt.Sprintf("%s；访问状态 %d", status, s.states))
	}
	return s.plans, nil
}

func (p *Plugin) prepare(ctx context.Context, input scheduler.GroupScoreInput) (*search, error) {
	if len(input.Pods) == 0 {
		return nil, fmt.Errorf("回溯搜索缺少本轮成员")
	}
	config := *p
	if config.MaxStates < 0 || config.MaxPlans < 0 {
		return nil, fmt.Errorf("搜索预算和候选数不能为负")
	}
	if config.MaxStates == 0 {
		config.MaxStates = 50000
	}
	if config.MaxPlans == 0 {
		config.MaxPlans = 4
	}
	s := &search{ctx: ctx, plugin: config, input: input, nodes: make(map[string]fwk.NodeInfo), assigned: make(map[workqueue.PodRef]string), decided: make([]bool, len(input.Pods))}
	for name, node := range input.NodeInfos {
		if node == nil || node.Node() == nil {
			return nil, fmt.Errorf("节点 %s 缺少 NodeInfo 或 Node", name)
		}
		s.nodes[name] = node.Snapshot()
	}
	identities := make(map[workqueue.PodRef]bool)
	ids := make(map[string]int)
	for i, pod := range input.Pods {
		if pod == nil || pod.UID == "" {
			return nil, fmt.Errorf("本轮成员缺少 Pod 或 UID")
		}
		ref := workqueue.PodRef{Name: pod.Name, UID: pod.UID}
		if identities[ref] {
			return nil, fmt.Errorf("本轮成员重复: %s", pod.Name)
		}
		identities[ref] = true
		info, err := framework.NewPodInfo(pod)
		if err != nil {
			return nil, err
		}
		candidates := slices.Clone(input.PodScores[ref])
		seen := make(map[string]bool)
		for _, candidate := range candidates {
			if seen[candidate.Node] || s.nodes[candidate.Node] == nil {
				return nil, fmt.Errorf("成员 %s 的候选节点重复或不存在: %s", pod.Name, candidate.Node)
			}
			seen[candidate.Node] = true
		}
		slices.SortStableFunc(candidates, func(a, b scheduler.NodeScore) int {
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
		s.members = append(s.members, member{pod: pod, ref: ref, info: info, candidates: candidates})
		if id := pod.Labels[scheduling.MemberIDLabel]; id != "" {
			if _, ok := ids[id]; ok {
				return nil, fmt.Errorf("重复成员标签: %s", id)
			}
			ids[id] = i
		}
	}
	if input.Placement != nil {
		for _, rule := range input.Placement.Communication {
			from, okFrom := ids[rule.From]
			to, okTo := ids[rule.To]
			if !okFrom || !okTo {
				return nil, fmt.Errorf("%w: 链路 %s 的端点不全在本轮", staging.ErrHandlerUnavailable, rule.Name)
			}
			if from == to || rule.Weight <= 0 {
				return nil, fmt.Errorf("链路 %s 的端点或权重无效", rule.Name)
			}
			if rank(rule.PreferredLevel) < 0 {
				return nil, fmt.Errorf("链路 %s 的靠近等级无效", rule.Name)
			}
			s.links = append(s.links, link{rule: rule, from: from, to: to})
		}
	}
	slices.SortStableFunc(s.links, func(a, b link) int {
		if a.rule.Priority > b.rule.Priority {
			return -1
		}
		if a.rule.Priority < b.rule.Priority {
			return 1
		}
		if a.rule.Name < b.rule.Name {
			return -1
		}
		if a.rule.Name > b.rule.Name {
			return 1
		}
		return 0
	})
	s.partial = input.Mode == workqueue.AllowPartial && len(s.links) == 0
	return s, nil
}

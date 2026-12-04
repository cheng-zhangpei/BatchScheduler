package communication

import (
	"context"
	"fmt"
	"maps"
	"slices"

	scheduling "batchscheduler/src/apis/scheduling/v1alpha1"
	"batchscheduler/src/group"
	"batchscheduler/src/scheduler"
	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/workqueue"
	corev1 "k8s.io/api/core/v1"
)

// AdaptiveBeam 用主候选和候补两份列表推进同一次组放置。
// 主候选每层继续试放；排名落后的部分方案可以进候补，下一层再比较。
type AdaptiveBeam struct {
	Width           int // 每层主列表最多保留多少套方案。
	ReserveWidth    int // 0 只运行主 Beam，可用于同预算对照。
	ReserveAttempts int // 一次进入候补后可以尝试多少次放置，跨层累计。
	MaxAttempts     int // 主搜索和候补共享，失败的试放也计入。
}

var _ planner.LinkPlacementPlugin = (*AdaptiveBeam)(nil)

func NewAdaptiveBeam() *AdaptiveBeam {
	return &AdaptiveBeam{Width: 4, ReserveWidth: 4, ReserveAttempts: 10, MaxAttempts: 512}
}

func (p *AdaptiveBeam) Validate() error {
	if p.Width <= 0 || p.MaxAttempts <= 0 || p.ReserveWidth < 0 || p.ReserveAttempts < 0 || (p.ReserveWidth > 0 && p.ReserveAttempts == 0) {
		return fmt.Errorf("候补搜索要求主宽度和总试放预算为正；候补宽度和次数不能为负，启用候补时次数须为正")
	}
	return nil
}

// Place 从一套空方案开始，先逐条放通信链路，再补没有链路的成员。
// 每层都接着上层的放置和占用继续试，最终把排名好的完整方案交给 Planner。
func (p *AdaptiveBeam) Place(ctx context.Context, input scheduler.GroupScoreInput) ([]planner.CandidatePlan, error) {
	return newBeamSearch(p, input).place(ctx)
}

func newBeamSearch(config *AdaptiveBeam, input scheduler.GroupScoreInput) *beamSearch {
	return &beamSearch{config: config, input: input, topology: New()}
}

func (s *beamSearch) place(ctx context.Context) ([]planner.CandidatePlan, error) {
	p, input := s.config, s.input
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if len(input.Pods) == 0 {
		return nil, fmt.Errorf("候补搜索缺少本轮成员")
	}
	var rules []scheduling.CommunicationLink
	if input.Placement != nil {
		rules = input.Placement.Communication
	}
	links, err := resolveLinks(input.Pods, rules)
	if err != nil {
		return nil, err
	}
	layers := placementLayers(input.Pods, links)
	main := []beamEntry{{trial: newTrial(input)}}
	var reserve []beamEntry
	var unplaced []planner.UnplacedMember
	allowPartial := input.Mode == workqueue.AllowPartial && len(links) == 0
	for i, layer := range layers {
		next, waiting, err := s.advance(ctx, layer, main, reserve)
		if err != nil {
			return nil, err
		}
		// 全局预算耗尽时，只有最后一层已产出的方案可以直接返回。
		if s.stopped && (i < len(layers)-1 || len(next) == 0) {
			return nil, s.noPlan()
		}
		if len(next) > 0 {
			main, reserve = next, waiting
			continue
		}
		if !allowPartial {
			return nil, s.noPlan()
		}
		// Partial 无链路时，保留上一层方案，把当前放不下的成员留给下一轮。
		unplaced = append(unplaced, planner.UnplacedMember{Pod: podRef(layer.pod), Failure: group.FailureInfo{
			Reason: workqueue.ReasonUnschedulable, Message: "本轮保留的方案放不下该成员",
		}})
	}
	if len(main[0].trial.plan.Placements) == 0 {
		return nil, s.noPlan()
	}
	plans := make([]planner.CandidatePlan, 0, len(main))
	for _, entry := range main {
		plan := entry.trial.plan
		plan.Unplaced = slices.Clone(unplaced)
		plans = append(plans, plan)
	}
	return plans, nil
}

// placementLayer 是一次共同的决策。所有分支都在同一层处理同一条链路或同一个成员。
type placementLayer struct {
	link *link
	pod  *corev1.Pod
}

// placementLayers 沿用链路的优先级顺序，链路走完后只补没出现在链路上的成员。
func placementLayers(pods []*corev1.Pod, links []link) []placementLayer {
	var layers []placementLayer
	linked := make(map[workqueue.PodRef]bool)
	for i := range links {
		l := &links[i]
		layers = append(layers, placementLayer{link: l})
		linked[podRef(l.From)], linked[podRef(l.To)] = true, true
	}
	for _, pod := range pods {
		if !linked[podRef(pod)] {
			layers = append(layers, placementLayer{pod: pod})
		}
	}
	return layers
}

type beamEntry struct {
	trial     *trial
	remaining int // 作为候补时还可以试放几次，晋级后按主候选的规则继续。
}

type beamSearch struct {
	config   *AdaptiveBeam
	input    scheduler.GroupScoreInput
	topology *Plugin
	attempts int
	limited  bool // 有合规候选被丢弃，或还有未尝试的位置。
	stopped  bool // 全局预算用尽，不能再试放。
}

// advance 把主候选和上一层的候补都推进一层，产出下一层的两份列表。
// 这样，候补晋级时双方已处理相同的链路和成员，可以直接比较组分。
func (s *beamSearch) advance(ctx context.Context, layer placementLayer, main, reserve []beamEntry) ([]beamEntry, []beamEntry, error) {
	// next 是本层主列表，waiting 是留给下一层的候补列表。
	var next, waiting []beamEntry
	addReserve := func(entry beamEntry) {
		if entry.trial == nil {
			return
		}
		if entry.remaining == 0 || insertBeam(&waiting, entry, s.config.ReserveWidth).trial != nil {
			s.limited = true
		}
	}
	// 1. 扩展主候选。挤不进主列表的合规方案拿到候补预算，留到下一层。
	for _, entry := range main {
		if err := s.expand(ctx, layer, entry.trial, nil, func(t *trial) {
			dropped := insertBeam(&next, beamEntry{trial: t}, s.config.Width)
			dropped.remaining = s.config.ReserveAttempts
			addReserve(dropped)
		}); err != nil {
			return nil, nil, err
		}
	}
	// 2. 推进上一层的候补。每个候补只带成绩最好的一个后继参加比较。
	for i := range reserve {
		var best []beamEntry
		entry := &reserve[i]
		if err := s.expand(ctx, layer, entry.trial, &entry.remaining, func(t *trial) {
			if insertBeam(&best, beamEntry{trial: t}, 1).trial != nil {
				s.limited = true
			}
		}); err != nil {
			return nil, nil, err
		}
		if len(best) == 0 {
			continue
		}
		// 3. 有空位就加入；满了就要超过当前最后一名。同分时原主候选留在原位。
		// 被挤下来的主候选获得候补预算，挑战落败的候补只带回它剩下的次数。
		challenger := best[0].trial
		dropped := insertBeam(&next, beamEntry{trial: challenger}, s.config.Width)
		dropped.remaining = s.config.ReserveAttempts
		if dropped.trial == challenger {
			dropped.remaining = entry.remaining
		}
		addReserve(dropped)
	}
	return next, waiting, nil
}

// insertBeam 先去掉位置完全一样的方案，再按组分保留前 width 项。
// 返回的是落选者，可能是刚提交的方案，也可能是被挤下来的原末位。
func insertBeam(pool *[]beamEntry, entry beamEntry, width int) beamEntry {
	at := len(*pool)
	for i, existing := range *pool {
		if maps.Equal(entry.trial.plan.Placements, existing.trial.plan.Placements) {
			return beamEntry{}
		}
		if at == len(*pool) && betterTrial(entry.trial, existing.trial) {
			at = i
		}
	}
	if at >= width {
		return entry
	}
	var dropped beamEntry
	if len(*pool) < width {
		*pool = append(*pool, beamEntry{})
	} else {
		dropped = (*pool)[width-1]
	}
	copy((*pool)[at+1:], (*pool)[at:])
	(*pool)[at] = entry
	return dropped
}

// noPlan 根据本轮有没有丢下分支，区分搜索受限和已经试完仍无解。
func (s *beamSearch) noPlan() error {
	if s.limited {
		return fmt.Errorf("%w: 候补 Beam 已试放 %d 次，仍有分支未探索", planner.ErrSearchBudgetExhausted, s.attempts)
	}
	return planner.ErrNoFeasiblePlan
}

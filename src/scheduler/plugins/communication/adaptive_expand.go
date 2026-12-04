package communication

import "context"

// expand 从父方案继承已选位置和资源账，再试本层的节点或节点对。
// 每次先扣预算，再在一份独立的方案上试放；只有通过资源和端口检查才交给排名。
func (s *beamSearch) expand(ctx context.Context, layer placementLayer, parent *trial, allowance *int, emit func(*trial)) error {
	if l := layer.link; l != nil {
		// 链路两端共用这个候选方案的资源账。先放的端点会占用后放端点能看到的容量。
		fromNodes, toNodes := parent.candidates(l.From, s.input), parent.candidates(l.To, s.input)
		for _, from := range fromNodes {
			for _, to := range toNodes {
				ok, err := s.takeAttempt(ctx, allowance)
				if !ok || err != nil {
					return err
				}
				candidate := parent.cloneFor(from.Node, to.Node)
				ok, err = candidate.place(l.From, from)
				if err != nil {
					return err
				}
				if !ok {
					continue
				}
				ok, err = candidate.place(l.To, to)
				if err != nil {
					return err
				}
				if ok {
					recordLink(candidate, *l, s.topology.actualLevel(s.input.NodeInfos, from.Node, to.Node))
					emit(candidate)
				}
			}
		}
		return nil
	}
	// 单成员这一层只试它自己的 Filter 候选节点。
	for _, node := range parent.candidates(layer.pod, s.input) {
		ok, err := s.takeAttempt(ctx, allowance)
		if !ok || err != nil {
			return err
		}
		candidate := parent.cloneFor(node.Node)
		ok, err = candidate.place(layer.pod, node)
		if err != nil {
			return err
		}
		if ok {
			emit(candidate)
		}
	}
	return nil
}

// takeAttempt 给一次节点或节点对试放计数。
// 主候选只扣全局预算，候补还要扣自己剩余的次数。
func (s *beamSearch) takeAttempt(ctx context.Context, allowance *int) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if s.attempts == s.config.MaxAttempts {
		s.limited, s.stopped = true, true
		return false, nil
	}
	if allowance != nil {
		if *allowance == 0 {
			s.limited = true
			return false, nil
		}
		*allowance = *allowance - 1
	}
	s.attempts++
	return true, nil
}

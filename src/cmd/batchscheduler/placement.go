package main

import (
	"fmt"

	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/scheduler/plugins/backtracking"
	"batchscheduler/src/scheduler/plugins/communication"
)

// placementConfig 只在启动时选择插件；运行中的 Unit 沿用同一套搜索配置。
type placementConfig struct {
	search    string
	maxPlans  int
	maxStates int
	adaptive  communication.AdaptiveBeam
}

func defaultPlacementConfig() placementConfig {
	defaults := communication.NewAdaptiveBeam()
	return placementConfig{search: "adaptive-beam", maxPlans: defaults.Width, maxStates: 50000, adaptive: *defaults}
}

func (c placementConfig) planner() (planner.Planner, error) {
	if c.maxPlans <= 0 || c.maxStates <= 0 {
		return planner.Planner{}, fmt.Errorf("placement-max-plans 和 placement-max-states 必须为正")
	}
	switch c.search {
	case "adaptive-beam":
		c.adaptive.Width = c.maxPlans
		if err := c.adaptive.Validate(); err != nil {
			return planner.Planner{}, err
		}
		return planner.Planner{Placement: &c.adaptive}, nil
	case "beam":
		plugin := communication.New()
		plugin.MaxPlans = c.maxPlans
		return planner.Planner{Placement: plugin}, nil
	case "backtracking":
		plugin := backtracking.New()
		plugin.MaxPlans, plugin.MaxStates = c.maxPlans, c.maxStates
		return planner.Planner{Placement: plugin}, nil
	default:
		return planner.Planner{}, fmt.Errorf("未知 placement-search %q，可选 adaptive-beam、beam 或 backtracking", c.search)
	}
}

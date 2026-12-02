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
}

func defaultPlacementConfig() placementConfig {
	return placementConfig{search: "beam", maxPlans: 4, maxStates: 50000}
}

func (c placementConfig) planner() (planner.Planner, error) {
	if c.maxPlans <= 0 || c.maxStates <= 0 {
		return planner.Planner{}, fmt.Errorf("placement-max-plans 和 placement-max-states 必须为正")
	}
	switch c.search {
	case "beam":
		plugin := communication.New()
		plugin.MaxPlans = c.maxPlans
		return planner.Planner{Placement: plugin}, nil
	case "backtracking":
		plugin := backtracking.New()
		plugin.MaxPlans, plugin.MaxStates = c.maxPlans, c.maxStates
		return planner.Planner{Placement: plugin}, nil
	default:
		return planner.Planner{}, fmt.Errorf("未知 placement-search %q，可选 beam 或 backtracking", c.search)
	}
}

package main

import (
	"testing"

	"batchscheduler/src/scheduler/plugins/backtracking"
	"batchscheduler/src/scheduler/plugins/communication"
)

func TestPlacementConfigKeepsExistingSearchByDefault(t *testing.T) {
	p, err := defaultPlacementConfig().planner()
	if err != nil {
		t.Fatal(err)
	}
	plugin, ok := p.Placement.(*communication.Plugin)
	if !ok || plugin.MaxPlans != 4 {
		t.Fatal("默认算法或原候选数量发生变化")
	}
}

func TestPlacementConfigSelectsBacktracking(t *testing.T) {
	c := placementConfig{search: "backtracking", maxPlans: 3, maxStates: 1234}
	p, err := c.planner()
	if err != nil {
		t.Fatal(err)
	}
	plugin, ok := p.Placement.(*backtracking.Plugin)
	if !ok || plugin.MaxPlans != 3 || plugin.MaxStates != 1234 {
		t.Fatal("新插件没有收到配置")
	}
}

func TestPlacementConfigRejectsInvalidSettings(t *testing.T) {
	for _, c := range []placementConfig{
		{search: "unknown", maxPlans: 4, maxStates: 50000},
		{search: "beam", maxPlans: 0, maxStates: 50000},
		{search: "backtracking", maxPlans: 4, maxStates: 0},
	} {
		if _, err := c.planner(); err == nil {
			t.Fatalf("错误配置未被拒绝: %+v", c)
		}
	}
}

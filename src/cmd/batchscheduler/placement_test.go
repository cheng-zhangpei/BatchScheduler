package main

import (
	"testing"

	"batchscheduler/src/scheduler/plugins/backtracking"
	"batchscheduler/src/scheduler/plugins/communication"
)

func TestPlacementConfigUsesAdaptiveBeamByDefault(t *testing.T) {
	c := defaultPlacementConfig()
	p, err := c.planner()
	if err != nil {
		t.Fatal(err)
	}
	adaptive, ok := p.Placement.(*communication.AdaptiveBeam)
	if !ok || adaptive.Width != 4 || adaptive.ReserveWidth != 4 || adaptive.ReserveAttempts != 10 || adaptive.MaxAttempts != 512 {
		t.Fatalf("默认候补搜索配置错误: %+v", p.Placement)
	}
	c.maxPlans, c.adaptive.ReserveWidth, c.adaptive.ReserveAttempts, c.adaptive.MaxAttempts = 2, 1, 3, 128
	p, err = c.planner()
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Placement.(*communication.AdaptiveBeam); got.Width != 2 || got.ReserveWidth != 1 || got.ReserveAttempts != 3 || got.MaxAttempts != 128 {
		t.Fatalf("自定义配置没有传入候补搜索: %+v", got)
	}
}

func TestPlacementConfigSelectsFixedBeam(t *testing.T) {
	c := defaultPlacementConfig()
	c.search = "beam"
	p, err := c.planner()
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
		{search: "adaptive-beam", maxPlans: 4, maxStates: 50000},
		{search: "unknown", maxPlans: 4, maxStates: 50000},
		{search: "beam", maxPlans: 0, maxStates: 50000},
		{search: "backtracking", maxPlans: 4, maxStates: 0},
	} {
		if _, err := c.planner(); err == nil {
			t.Fatalf("错误配置未被拒绝: %+v", c)
		}
	}
}

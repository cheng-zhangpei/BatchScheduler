package planner

import "errors"

// ErrNoFeasiblePlan means this search found no complete placement for the unit.
var ErrNoFeasiblePlan = errors.New("本轮未找到可行组方案")

// ErrSearchBudgetExhausted 表示搜索预算用完且尚未找到方案，不等于证明资源放不下。
var ErrSearchBudgetExhausted = errors.New("组放置搜索预算已耗尽")

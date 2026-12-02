package executor

import (
	"fmt"
	"testing"
	"time"

	"batchscheduler/src/scheduler/planner"
	"batchscheduler/src/workqueue"
)

func TestSearchBudgetFailureIsNotResourceShortage(t *testing.T) {
	f := executionFailure(fmt.Errorf("规划停止: %w", planner.ErrSearchBudgetExhausted))
	if f.Reason != workqueue.ReasonSearchBudgetExhausted {
		t.Fatalf("错误分类不正确: %+v", f)
	}
	if _, err := workqueue.PlanRetry(f.Reason, time.Time{}); err == nil {
		t.Fatal("同一搜索预算不应自动退避空转")
	}
	f = executionFailure(planner.ErrNoFeasiblePlan)
	if f.Reason != workqueue.ReasonUnschedulable {
		t.Fatal("旧算法错误分类发生变化")
	}
}

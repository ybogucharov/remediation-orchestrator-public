// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type statusPhaseBindingCalls struct {
	compact  []history.GetScreenTestStatusesByDatacenterNodeIDsArgs
	byID     []history.GetHistoryEventsByDatacenterNodeIDsArgs
	hostname []history.GetLatestEventForAllScreenTestRunsArgs
}

func runStatusPhaseStarlark(t *testing.T, body string, version *workflow.Version) (statusPhaseBindingCalls, error) {
	t.Helper()

	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	if version != nil {
		env.OnGetVersion("screentest_get_status_by_datacenter_node_id", workflow.DefaultVersion, 2).Return(*version)
	}
	env.OnGetVersion("screentest_get_status_kg_filter", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)

	var calls statusPhaseBindingCalls
	compact := func(_ context.Context, args history.GetScreenTestStatusesByDatacenterNodeIDsArgs) (*history.GetScreenTestStatusesByDatacenterNodeIDsResult, error) {
		calls.compact = append(calls.compact, args)
		return &history.GetScreenTestStatusesByDatacenterNodeIDsResult{Statuses: map[string]*history.NodeScreenTestStatus{
			"id-01": {
				DatacenterNodeID: "id-01", EventType: history.EventTypeRunning, OccurredAt: time.Unix(200, 0),
				NumberOfRuns: 3, NumberOfRunsByEventType: map[string]int{"PASSED": 1, "FAILED": 1},
				VerdictEventType: history.EventTypePassed, VerdictOccurredAt: time.Unix(100, 0),
			},
		}}, nil
	}
	byID := func(_ context.Context, args history.GetHistoryEventsByDatacenterNodeIDsArgs) (*history.GetHistoryEventsByDatacenterNodeIDsResult, error) {
		calls.byID = append(calls.byID, args)
		return &history.GetHistoryEventsByDatacenterNodeIDsResult{}, nil
	}
	hostname := func(_ context.Context, args history.GetLatestEventForAllScreenTestRunsArgs) (*history.GetLatestEventForAllScreenTestRunsResult, error) {
		calls.hostname = append(calls.hostname, args)
		return &history.GetLatestEventForAllScreenTestRunsResult{}, nil
	}
	m := &Module{
		config:               &ModuleConfig{DefaultLookback: "24h"},
		nodeRegistryProvider: &pipelineReadRegistry{nodes: map[string]string{"node01": "id-01"}},
		wfOps: WorkflowOps{HasEntrypointFn: func(workflow.Context, scriptrt.EntrypointType, string, string) (bool, error) {
			return true, nil
		}},
		getScreenTestStatusesByDatacenterNodeIDsFn: temporalutil.NewExecuteActivityFunc("screentest", "get_screen_test_statuses_by_datacenter_node_ids", compact, temporalutil.DefaultFastTimeout),
		getHistoryEventsByDatacenterNodeIDsFn:      temporalutil.NewExecuteActivityFunc("screentest", "get_history_events_by_datacenter_node_ids", byID, temporalutil.DefaultFastTimeout),
		getLatestEventForAllScreenTestRunsFn:       temporalutil.NewExecuteActivityFunc("screentest", "get_latest_event_for_all_screen_test_runs", hostname, temporalutil.DefaultFastTimeout),
	}
	env.RegisterActivityWithOptions(compact, activity.RegisterOptions{Name: "screentest/get_screen_test_statuses_by_datacenter_node_ids"})
	env.RegisterActivityWithOptions(byID, activity.RegisterOptions{Name: "screentest/get_history_events_by_datacenter_node_ids"})
	env.RegisterActivityWithOptions(hostname, activity.RegisterOptions{Name: "screentest/get_latest_event_for_all_screen_test_runs"})
	return calls, executeBindingScript(t, env, m, body)
}

func executeBindingScript(t *testing.T, env *testsuite.TestWorkflowEnvironment, m *Module, body string) error {
	t.Helper()
	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(m.Doc(), func(s *scriptrt.Session, logger *slog.Logger) scriptrt.StarDict {
			return m.ToStarDict(s, logger)
		}, m.StarTypes()...)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "screentest-binding.star", Contents: body})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		value, err := session.GetGlobal("main")
		if err != nil {
			return err
		}
		fn, ok := value.(*starlark.Function)
		if !ok {
			return errors.New("main is not a Starlark function")
		}
		_, err = scriptrt.ExecuteFn(ctx, rt, fn, nil)
		return err
	})
	return env.GetWorkflowError()
}

func TestGetStatusPhaseBindingPreservesSourceTagsAndStatus(t *testing.T) {
	base := history.GetScreenTestStatusesByDatacenterNodeIDsArgs{
		ScriptName: "dispatch.star", WorkflowName: createEntrypointName("dispatch"),
		DatacenterNodeIDs: []string{"id-01"}, Tags: []string{"pipeline", "repair"}, Lookback: 24 * time.Hour,
	}
	tests := []struct {
		name string
		call string
		want history.GetScreenTestStatusesByDatacenterNodeIDsArgs
	}{
		{name: "omitted", call: `screentest.get_status("dispatch.star", "dispatch", ["node01"], tags=["pipeline", "repair"])`, want: base},
		{name: "explicit_empty", call: `screentest.get_status("dispatch.star", "dispatch", ["node01"], tags=["pipeline", "repair"], phase_name="")`, want: base},
		{name: "explicit_none", call: `screentest.get_status("dispatch.star", "dispatch", ["node01"], tags=["pipeline", "repair"], phase_name=None)`, want: base},
		{name: "all_old_arguments", call: `screentest.get_status("dispatch.star", "dispatch", ["node01"], tags=["pipeline", "repair"], lookback="2h", apply_resets=True, pipeline_script_name="pipeline.star", pipeline_entrypoint_name="live", verdict_event_types=["PASSED", "FAILED"])`, want: history.GetScreenTestStatusesByDatacenterNodeIDsArgs{
			ScriptName: "dispatch.star", WorkflowName: createEntrypointName("dispatch"), DatacenterNodeIDs: []string{"id-01"},
			Tags: []string{"pipeline", "repair"}, Lookback: 2 * time.Hour, ApplyResets: true,
			PipelineScriptName: "pipeline.star", PipelineEntrypointName: "live", VerdictEventTypes: []string{"PASSED", "FAILED"},
		}},
		{name: "explicit_phase_name", call: `screentest.get_status("dispatch.star", "dispatch", ["node01"], tags=["pipeline", "repair"], lookback="2h", apply_resets=True, pipeline_script_name="pipeline.star", pipeline_entrypoint_name="live", verdict_event_types=["PASSED", "FAILED"], phase_name="Custom smoke:1")`, want: history.GetScreenTestStatusesByDatacenterNodeIDsArgs{
			ScriptName: "dispatch.star", WorkflowName: createEntrypointName("dispatch"), DatacenterNodeIDs: []string{"id-01"},
			Tags: []string{"pipeline", "repair"}, PhaseName: "Custom smoke:1", Lookback: 2 * time.Hour, ApplyResets: true,
			PipelineScriptName: "pipeline.star", PipelineEntrypointName: "live", VerdictEventTypes: []string{"PASSED", "FAILED"},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls, err := runStatusPhaseStarlark(t, fmt.Sprintf(`
def main():
    statuses = %s
    status = statuses["node01"]
    if len(statuses) != 1 or status.hostname != "node01" or status.datacenter_node_id != "id-01":
        fail("hostname projection changed")
    if status.script_name != "dispatch.star" or status.workflow_name != "dispatch":
        fail("test identity changed")
    if status.event_type != "RUNNING" or status.number_of_runs != 3:
        fail("raw status changed")
    if status.number_of_runs_by_event_type != {"PASSED": 1, "FAILED": 1}:
        fail("attempt counts changed")
    if status.verdict_event_type != "PASSED" or status.verdict_occurred_at == status.occurred_at:
        fail("verdict projection changed")
`, tt.call), nil)
			if err != nil {
				t.Fatalf("get_status: %v", err)
			}
			if len(calls.compact) != 1 || len(calls.byID) != 0 || len(calls.hostname) != 0 {
				t.Fatalf("activity calls = %+v, want one compact read", calls)
			}
			got := calls.compact[0]
			if len(got.VerdictEventTypes) == 0 {
				got.VerdictEventTypes = nil
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("activity args = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestGetStatusPhaseBindingRejectsUnconvertiblePhaseBeforeRead(t *testing.T) {
	calls, err := runStatusPhaseStarlark(t, `
def main():
    screentest.get_status("dispatch.star", "dispatch", ["node01"], phase_name=["smoke"])
`, nil)
	if err == nil || !strings.Contains(err.Error(), "phase_name") {
		t.Fatalf("get_status error = %v, want invalid phase_name error", err)
	}
	if len(calls.compact)+len(calls.byID)+len(calls.hostname) != 0 {
		t.Errorf("activity calls = %+v, want no reads for invalid phase_name", calls)
	}
}

func TestGetStatusPhaseBindingRetainsLegacyReadBranches(t *testing.T) {
	for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
		t.Run(fmt.Sprintf("version_%d", version), func(t *testing.T) {
			calls, err := runStatusPhaseStarlark(t, `
def main():
    screentest.get_status("dispatch.star", "dispatch", ["node01"], tags=["pipeline", "repair"], lookback="2h", apply_resets=True, pipeline_script_name="pipeline.star", pipeline_entrypoint_name="live", verdict_event_types=["PASSED"])
`, &version)
			if err != nil {
				t.Fatalf("legacy read: %v", err)
			}
			if len(calls.compact) != 0 {
				t.Fatalf("compact reads = %d, want recorded legacy path", len(calls.compact))
			}
			if version == workflow.DefaultVersion {
				want := history.GetLatestEventForAllScreenTestRunsArgs{
					ScriptName: "dispatch.star", WorkflowName: createEntrypointName("dispatch"), Nodes: []string{"node01"}, Tags: []string{"pipeline", "repair"},
				}
				if !reflect.DeepEqual(calls.hostname, []history.GetLatestEventForAllScreenTestRunsArgs{want}) || len(calls.byID) != 0 {
					t.Errorf("activity calls = %+v, want unchanged hostname args %+v", calls, want)
				}
				return
			}
			want := history.GetHistoryEventsByDatacenterNodeIDsArgs{
				ScriptName: "dispatch.star", WorkflowName: createEntrypointName("dispatch"), DatacenterNodeIDs: []string{"id-01"},
				Tags: []string{"pipeline", "repair"}, Lookback: 2 * time.Hour, ApplyResets: true,
				PipelineScriptName: "pipeline.star", PipelineEntrypointName: "live",
			}
			if !reflect.DeepEqual(calls.byID, []history.GetHistoryEventsByDatacenterNodeIDsArgs{want}) || len(calls.hostname) != 0 {
				t.Errorf("activity calls = %+v, want unchanged ID args %+v", calls, want)
			}
		})
	}
}

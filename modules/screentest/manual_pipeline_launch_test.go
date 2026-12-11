// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/history"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

func TestRunWithPipelineConfig(t *testing.T) {
	for _, tc := range []struct {
		kind     pipeline.LaunchScreenTestResultKind
		id, want string
	}{
		{pipeline.LaunchScreenTestLaunched, "wf", ""},
		{pipeline.LaunchScreenTestPartial, "wf", ""},
		{pipeline.LaunchScreenTestRefused, "", "node-b"},
		{pipeline.LaunchScreenTestErrored, "", "bad options"},
		{pipeline.LaunchScreenTestUnknown, "attempted-wf", "attempted-wf"},
		{pipeline.LaunchScreenTestUnknown, "", "may have started"},
	} {
		t.Run(string(tc.kind)+tc.id, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			prepare := func(_ context.Context, a manualPipelineLaunchArgs) (*pipeline.LaunchScreenTestsCall, error) {
				if a.Pipeline != "bringup" || a.Phase != "MNST" || strings.Join(a.Hostnames, ",") != "node-a,node-b" {
					t.Errorf("args %+v", a)
				}
				return &pipeline.LaunchScreenTestsCall{StaggerSeconds: 1, Requests: []pipeline.LaunchScreenTestRequest{{Hostnames: a.Hostnames}}}, nil
			}
			calls := 0
			launch := func(_ context.Context, a launchScreenTestsArgs) (*launchScreenTestsResult, error) {
				calls++
				return &launchScreenTestsResult{Results: []pipeline.LaunchScreenTestResult{{Kind: tc.kind, Accepted: []string{"node-a"}, WorkflowID: tc.id, RunID: "run", Error: "bad options"}}}, nil
			}
			m := &Module{
				config: &ModuleConfig{}, prepareManualPipelineLaunchFn: temporalutil.NewExecuteActivityFunc("screentest", "prepare_manual_pipeline_launch", prepare, temporalutil.DefaultFastTimeout),
				launchScreenTestsFn: temporalutil.NewExecuteActivityFunc("screentest", "launch_screen_tests", launch, temporalutil.DefaultFastTimeout),
			}
			env.RegisterActivityWithOptions(prepare, activity.RegisterOptions{Name: "screentest/prepare_manual_pipeline_launch"})
			env.RegisterActivityWithOptions(launch, activity.RegisterOptions{Name: "screentest/launch_screen_tests"})
			err := executeBindingScript(t, env, m, `def main():
    workflow_id, run_id = screentest.run_with_pipeline_config("bringup", "mnst", ["node-a", "node-b"])
    if (workflow_id, run_id) != ("wf", "run"):
        fail("unexpected launch IDs")
`)
			if calls != 1 || (tc.want == "" && err != nil) || (tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want))) {
				t.Fatalf("calls=%d error=%v want %q", calls, err, tc.want)
			}
		})
	}
}

type manualTestRegistry struct{ pipelineReadRegistry }

func (r *manualTestRegistry) ListNodesWithFiltersCtx(_ context.Context, args noderegistry.ListNodesWithFiltersArgs) (*noderegistry.ListNodesWithFiltersResult, error) {
	if args.SyncStatus != noderegistry.SyncStatusCurrent {
		panic("expected current node identities")
	}
	return &noderegistry.ListNodesWithFiltersResult{Nodes: []*noderegistry.DatacenterNode{{Hostname: "n2", DatacenterNodeID: "id2"}, {Hostname: "n1", DatacenterNodeID: "id1"}}}, nil
}

func TestManualPipelinePhaseEvidence(t *testing.T) {
	db := dbtest.NewMaestroTestDB(t)
	tenant := uuid.New()
	ctx := tenantcontext.WithTenantIDInContext(ctxForTenant(t, tenant), launchTestTenantID)
	scope := pipeline.PipelineScope{ScriptName: "pipeline.star", EntrypointName: "run"}
	var scriptID uuid.UUID
	if err := db.QueryRow(ctx, "INSERT INTO scripts (tenant_uuid,name,contents) VALUES ($1,$2,$3) RETURNING id", tenant, scope.ScriptName, "# test").Scan(&scriptID); err != nil {
		t.Fatal(err)
	}
	raw := fourPhaseHoldingRoleSpec()
	const name = "bringup"
	raw["name"] = name
	suites := raw["suites"].(map[string]any)
	for _, suite := range []string{"mnst", "mrst"} {
		suites[suite] = map[string]any{"script_name": "test.star", "workflow_name": "dispatch", "invocations": []any{map[string]any{"test_entry_point": map[string]any{"reference": "diag:smoke", "test_type": "SNST"}}}}
	}
	spec, err := pipeline.EncodeSpec(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err = pipeline.RegisterPipeline(ctx, db, pipeline.RegisterPipelineArgs{Scope: scope, Name: name, ScriptID: scriptID, Spec: spec}); err != nil {
		t.Fatal(err)
	}
	sta := &screentestActivities{module: &Module{pool: db, nodeRegistryProvider: &manualTestRegistry{}}}
	args := manualPipelineLaunchArgs{Pipeline: name, Phase: "MRST", Hostnames: []string{"n1", "n2"}}
	h := newLaunchHarness(t)
	h.tick = false
	launcher := h.launcher(workflowexec.NewTenantExecutor(workflowexec.ModeMulti))
	baseLoad := launcher.loadTest
	launcher.loadTest = func(ctx context.Context, script, entry string) (*launchableScreenTest, error) {
		test, err := baseLoad(ctx, script, entry)
		if err == nil {
			if entry == createEntrypointName("dispatch") {
				test.options.Contract = ContractDispatch
			} else {
				test.options.LaunchArgs = nil
			}
		}
		return test, err
	}
	launch := func(args manualPipelineLaunchArgs) (ScreenTestOptions, pipeline.LaunchScreenTestResult) {
		t.Helper()
		call, err := sta.prepareManualPipelineLaunch(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		req := call.Requests[0]
		if req.Dispatch != nil && !slices.Equal(req.Dispatch.DatacenterNodeIDs, []string{"id1", "id2"}) {
			t.Fatalf("dispatch IDs %v", req.Dispatch.DatacenterNodeIDs)
		}
		results, err := runLaunchActivity(t, launcher, ctx, launchScreenTestsArgs{RunID: scriptID.String(), Requests: call.Requests, DispatchInvocations: call.DispatchInvocations, DispatchSender: call.DispatchSender})
		if err != nil || len(results) != 1 || results[0].Kind != pipeline.LaunchScreenTestLaunched {
			t.Fatalf("results=%+v err=%v", results, err)
		}
		return h.startArgs[len(h.startArgs)-1], results[0]
	}
	opts, started := launch(args)
	again, second := launch(args)
	if started.WorkflowID == second.WorkflowID || opts.LaunchArgs[sharedresultstore.DispatchContractLaunchArg] == again.LaunchArgs[sharedresultstore.DispatchContractLaunchArg] {
		t.Fatal("two calls shared a workflow or dispatch identity")
	}
	var orchestrationID int64
	savePass := func(opts ScreenTestOptions, started pipeline.LaunchScreenTestResult) {
		t.Helper()
		run := ScreenTestRun{WorkflowID: started.WorkflowID, RunID: started.RunID, ScriptName: opts.ScriptName, EntrypointName: opts.EntrypointName, Tags: opts.Tags, NodeSelection: opts.NodeSelection, FixedPhaseConfigs: opts.FixedPhaseConfigs, CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := Insert(ctx, db, &run); err != nil {
			t.Fatal(err)
		}
		host, id := "n1", "id1"
		orchestrationID++
		if err := history.Insert(ctx, db, &history.ScreenTestHistory{OrchestrationID: orchestrationID, OccurredAt: time.Now(), Hostname: &host, DatacenterNodeID: &id, EventType: history.EventTypePassed, WorkflowID: started.WorkflowID, RunID: started.RunID, TestKind: "test", PhaseName: &opts.FixedPhaseConfigs[0].PhaseName}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(opts ScreenTestOptions, tag, phase string, want int) {
		t.Helper()
		res, err := history.NewHistoryActivities(db, nil).GetScreenTestStatusesByDatacenterNodeIDs(ctx, history.GetScreenTestStatusesByDatacenterNodeIDsArgs{ScriptName: opts.ScriptName, WorkflowName: opts.EntrypointName, DatacenterNodeIDs: []string{"id1"}, Tags: []string{tag}, PhaseName: phase})
		if err != nil {
			t.Fatal(err)
		}
		runs := 0
		if node := res.Statuses["id1"]; node != nil {
			runs = node.NumberOfRuns
			if runs > 0 && node.EventType != history.EventTypePassed {
				t.Errorf("status=%+v", node)
			}
		}
		if runs != want {
			t.Errorf("pipeline %s phase %s: got %d runs, want %d", tag, phase, runs, want)
		}
	}
	savePass(opts, started)
	read(opts, name, "MRST", 1)
	read(opts, name, "MNST", 0)
	read(opts, "another_pipeline", "MRST", 0)
	args.Phase = "SNST"
	plain, plainRun := launch(args)
	savePass(plain, plainRun)
	read(plain, name, "", 1)
	args.Phase = "missing"
	if _, err := sta.prepareManualPipelineLaunch(ctx, args); err == nil {
		t.Fatal("accepted unknown phase")
	}
}

func TestManualLaunchInputErrors(t *testing.T) {
	for _, tt := range []struct {
		nodes []string
		want  string
	}{{nil, "at least one"}, {[]string{" "}, "blank"}, {[]string{"a", "a"}, "repeats"}} {
		_, _, err := (&Module{}).runWithPipelineConfig(nil, "bringup", "MRST", tt.nodes)
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Fatalf("%v: %v", tt.nodes, err)
		}
	}
	for _, rows := range []*noderegistry.ListNodesWithFiltersResult{nil, {Nodes: []*noderegistry.DatacenterNode{{Hostname: "a", DatacenterNodeID: "x"}, {Hostname: "a", DatacenterNodeID: "y"}}}} {
		if _, err := manualDispatchNodeIDs([]string{"a"}, rows); err == nil {
			t.Fatalf("expected a node identity error for %v", rows)
		}
	}
}

func TestRunWithPipelineConfigUnknownPhase(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	attempts := 0
	prepare := func(context.Context, manualPipelineLaunchArgs) (*pipeline.LaunchScreenTestsCall, error) {
		attempts++
		return nil, errors.New("unknown phase UNKNOWN")
	}
	m := &Module{config: &ModuleConfig{}, prepareManualPipelineLaunchFn: temporalutil.NewExecuteActivityFunc("screentest", "prepare_manual_pipeline_launch", prepare, temporalutil.DefaultFastTimeout)}
	env.RegisterActivityWithOptions(prepare, activity.RegisterOptions{Name: "screentest/prepare_manual_pipeline_launch"})
	err := executeBindingScript(t, env, m, `def main():
    screentest.run_with_pipeline_config("bringup", "UNKNOWN", ["node-a"])
`)
	if err == nil || !strings.Contains(err.Error(), "unknown phase UNKNOWN") || attempts != 1 {
		t.Fatalf("attempts=%d error=%v", attempts, err)
	}
}

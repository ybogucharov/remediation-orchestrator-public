// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The launcher wrapper: dispatches one planned test through the screentest
// module's orchestration. Platform-neutral — which scheduler runs underneath
// a test is the screentest module's concern, never this seam's
package touchless

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
)

// touchlessEngineIdentity attributes the engine's own resets
const touchlessEngineIdentity = "touchless-engine"

const dispatchWorkflowNamingChangeID = "touchless_dispatch_workflow_naming"

// screentestLauncher implements ScreenTestCapability over the screentest module
type screentestLauncher struct {
	screentest screentestModule
	// maxParallel is passed explicitly: the screentest module's unset-config
	// default is sized for interactive use and would silently throttle the pipeline
	maxParallel int
	// resolved holds this tick's tests; the launcher is built per tick, so a
	// replay rebuilds it from the same recorded lookups
	resolved map[testIdentity]ResolvedScreenTest
	// Batches and phases share this tick's launcher, so repeated dispatches
	// cannot reuse identities by restarting a batch-local sequence.
	dispatchLaunchSequence uint64
}

type testIdentity struct {
	scriptName, workflowName string
}

var _ ScreenTestCapability = (*screentestLauncher)(nil)

func newScreentestLauncher(module screentestModule, bindings pipelineBindings) *screentestLauncher {
	return &screentestLauncher{screentest: module, maxParallel: bindings.maxParallelTests, resolved: map[testIdentity]ResolvedScreenTest{}}
}

// ResolveTest looks each test up once per tick; a test two phases share
// resolves at the first
func (l *screentestLauncher) ResolveTest(ctx workflow.Context, phase pipeline.PhaseType, test suite) error {
	identity := testIdentity{scriptName: test.ScriptName, workflowName: test.WorkflowName}
	resolved, done := l.resolved[identity]
	if !done {
		var err error
		resolved, err = l.screentest.ResolveScreenTest(ctx, test.ScriptName, test.WorkflowName)
		if err != nil {
			return fmt.Errorf("phase %s test %s/%s: %w", phase, test.ScriptName, test.WorkflowName, err)
		}
	}
	if err := validateDispatchContractBinding(phase, test, resolved); err != nil {
		return err
	}
	if !done {
		l.resolved[identity] = resolved
	}
	return nil
}

// validateDispatchContractBinding keeps the suite and validator declarations
// paired. Otherwise a deterministic configuration error would surface only
// after can_launch and repeat on every tick.
func validateDispatchContractBinding(phase pipeline.PhaseType, test suite, resolved ResolvedScreenTest) error {
	hasInvocations := len(test.Invocations) > 0
	declaresContract := resolved.DeclaresLaunchArg(sharedresultstore.DispatchContractLaunchArg)
	if hasInvocations == declaresContract {
		return nil
	}
	if hasInvocations {
		return fmt.Errorf(
			"phase %s test %s/%s declares invocations, but its validator does not declare launch argument %q",
			phase, test.ScriptName, test.WorkflowName, sharedresultstore.DispatchContractLaunchArg,
		)
	}
	return fmt.Errorf(
		"phase %s test %s/%s uses a validator that declares launch argument %q, but its suite entry declares no invocations",
		phase, test.ScriptName, test.WorkflowName, sharedresultstore.DispatchContractLaunchArg,
	)
}

// RegisterPipeline relays to the screentest module's pipeline registry
func (l *screentestLauncher) RegisterPipeline(ctx workflow.Context, args pipeline.RegisterPipelineArgs) error {
	return l.screentest.RegisterPipeline(ctx, args)
}

// GetOrCreatePipelineRun relays to the screentest module's own upsert
func (l *screentestLauncher) GetOrCreatePipelineRun(ctx workflow.Context, scope pipeline.ResolvedScope) (int64, error) {
	return l.screentest.GetOrCreatePipelineRun(ctx, scope.Scope())
}

// Launch dispatches with the plan's launch floor: a gate verdict below it
// is refused whole, naming the blocked nodes, and resolves on a later tick;
// at or above it, the gate's accepted set launches and the outcome names it
func (l *screentestLauncher) Launch(ctx workflow.Context, scope pipeline.ResolvedScope, req LaunchRequest) (*LaunchOutcome, error) {
	if err := validateLaunchRequest(req); err != nil {
		return nil, err
	}
	var launchArgsFor pipeline.LaunchArgsFor
	var workflowIDPipelineName string
	phaseName := recordedPhaseName(req.Phase, req.suite())
	if len(req.Invocations) > 0 {
		l.dispatchLaunchSequence++
		launchSequence := l.dispatchLaunchSequence
		if workflow.GetVersion(ctx, dispatchWorkflowNamingChangeID, workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			workflowIDPipelineName = scope.Scope().EntrypointName
		}
		launchArgsFor = func(launchable []string) (map[string]any, error) {
			return dispatchLaunchArgs(ctx, req, launchable, launchSequence)
		}
	}
	resolved, ok := l.resolved[testIdentity{scriptName: req.TestScriptName, workflowName: req.TestWorkflowName}]
	if !ok {
		return nil, fmt.Errorf("launch of %s/%s for phase %s was never resolved this tick; refusing a producer bug", req.TestScriptName, req.TestWorkflowName, req.Phase)
	}
	hostnames := hostnamesOf(req.Nodes)
	// a replay must see the parallelism the original run dispatched with, not the worker's current config
	var maxParallel int
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return l.maxParallel
	})
	if err := encoded.Get(&maxParallel); err != nil {
		return nil, fmt.Errorf("read launch parallelism for %s/%s: %w", req.TestScriptName, req.TestWorkflowName, err)
	}
	launched, workflowID, launchable, err := l.screentest.LaunchScreenTest(ctx, ScreenTestLaunchArgs{
		ScreenTestLaunchOptions: pipeline.ScreenTestLaunchOptions{
			Hostnames: hostnames, Tags: req.runTags(scope.RunSelectionTag()),
			MaxParallelTests: maxParallel, LaunchArgsFor: launchArgsFor,
			MinLaunchable: req.MinLaunchable, PhaseName: phaseName,
			WorkflowIDPipelineName: workflowIDPipelineName,
		},
		Test: resolved,
	})
	if err != nil {
		return nil, fmt.Errorf("launch %s/%s on %d nodes: %w", req.TestScriptName, req.TestWorkflowName, len(hostnames), err)
	}
	if !launched {
		outcome := refusedOutcome(hostnames, launchable)
		return &outcome, nil
	}
	return &LaunchOutcome{WorkflowID: workflowID, Launched: launchable}, nil
}

// refusedOutcome names the requested nodes the gate left out of accepted
func refusedOutcome(hostnames, accepted []string) LaunchOutcome {
	acceptedSet := make(map[string]bool, len(accepted))
	for _, hostname := range accepted {
		acceptedSet[hostname] = true
	}
	blocked := make([]string, 0)
	for _, hostname := range hostnames {
		if !acceptedSet[hostname] {
			blocked = append(blocked, hostname)
		}
	}
	// the gate is the test's own registered can_launch — this wrapper
	// cannot know its semantics, so it claims no reason code; the text
	// names the blocked nodes and a code-aware layer can say more later
	return LaunchOutcome{
		IsRefused: true,
		Blocked:   blocked,
		Reason: fmt.Sprintf("%d of %d nodes are not launchable (%s)",
			len(blocked), len(hostnames), strings.Join(blocked, ",")),
	}
}

// LaunchAll sends the launches as one batch call. A request this wrapper
// refuses is answered with its error and never sent. Every run's workflow ID
// names the pipeline, so two pipelines launching one test stay apart
func (l *screentestLauncher) LaunchAll(ctx workflow.Context, scope pipeline.ResolvedScope, reqs []LaunchRequest, staggerSeconds int, startedEarlier bool) []LaunchAnswer {
	answers := make([]LaunchAnswer, len(reqs))
	// a replay must see the parallelism the original run dispatched with, not the worker's current config
	var maxParallel int
	if err := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return l.maxParallel
	}).Get(&maxParallel); err != nil {
		for i := range answers {
			answers[i].Err = fmt.Errorf("read launch parallelism: %w", err)
		}
		return answers
	}
	call := pipeline.LaunchScreenTestsCall{StaggerSeconds: staggerSeconds, StartedEarlier: startedEarlier, DispatchSender: dispatchSenderTouchless}
	var sent []int
	for i, req := range reqs {
		if err := validateLaunchRequest(req); err != nil {
			answers[i].Err = err
			continue
		}
		if _, ok := l.resolved[testIdentity{scriptName: req.TestScriptName, workflowName: req.TestWorkflowName}]; !ok {
			answers[i].Err = fmt.Errorf("launch of %s/%s for phase %s was never resolved this tick; refusing a producer bug", req.TestScriptName, req.TestWorkflowName, req.Phase)
			continue
		}
		if len(req.Invocations) > 0 {
			l.dispatchLaunchSequence++
		}
		appendLaunchRequest(&call, req, scope.RunSelectionTag(), maxParallel, l.dispatchLaunchSequence)
		sent = append(sent, i)
	}
	if len(sent) == 0 {
		return answers
	}
	results := l.screentest.LaunchScreenTests(ctx, call)
	for k, i := range sent {
		if len(results) != len(sent) {
			answers[i].Outcome = unknownOutcome(hostnamesOf(reqs[i].Nodes), fmt.Sprintf("launch call answered %d results for %d requests", len(results), len(sent)))
			continue
		}
		answers[i] = launchAnswerOf(call.Requests[k].Hostnames, results[k])
	}
	return answers
}

// launchAnswerOf reads one batch result. Accepted is left out when the gate
// took every node, and a kind this engine does not know may have started
func launchAnswerOf(hostnames []string, result pipeline.LaunchScreenTestResult) LaunchAnswer {
	switch result.Kind {
	case pipeline.LaunchScreenTestLaunched, pipeline.LaunchScreenTestPartial:
		launched := hostnames
		if result.Accepted != nil {
			launched = result.Accepted
		}
		return LaunchAnswer{Outcome: LaunchOutcome{WorkflowID: result.WorkflowID, Launched: launched}}
	case pipeline.LaunchScreenTestRefused:
		return LaunchAnswer{Outcome: refusedOutcome(hostnames, result.Accepted)}
	case pipeline.LaunchScreenTestErrored:
		return LaunchAnswer{Err: errors.New(result.Error)}
	case pipeline.LaunchScreenTestUnknown:
		return LaunchAnswer{Outcome: unknownOutcome(hostnames, result.Error)}
	default:
		return LaunchAnswer{Outcome: unknownOutcome(hostnames, fmt.Sprintf("launch answered unrecognized result kind %q", result.Kind))}
	}
}

// validateLaunchRequest catches the producer bugs a real dispatch must never
// reach: an empty cohort, an unnamed test, or a request nobody assigned to a
// phase
func validateLaunchRequest(req LaunchRequest) error {
	if len(req.Nodes) == 0 {
		return fmt.Errorf("launch of %s/%s names no nodes; refusing a producer bug", req.TestScriptName, req.TestWorkflowName)
	}
	if req.TestScriptName == "" || req.TestWorkflowName == "" {
		return fmt.Errorf("launch for phase %s does not name the test to dispatch; refusing a producer bug", req.Phase)
	}
	if req.Phase == "" {
		return fmt.Errorf("launch of %s/%s belongs to no phase; refusing a producer bug", req.TestScriptName, req.TestWorkflowName)
	}
	return nil
}

// ResetPhaseTest stamps the attribution and clock a planner may not read
func (l *screentestLauncher) ResetPhaseTest(ctx workflow.Context, scope pipeline.ResolvedScope, req ResetPhaseTestRequest) error {
	hostnames := make(map[string]string, len(req.Nodes))
	for _, node := range req.Nodes {
		hostnames[node.DatacenterNodeID] = node.Hostname
	}
	return l.screentest.ResetPipelineTests(ctx, pipeline.ResetPipelineTestsArgs{
		Scope: scope.Scope(),
		Phase: req.Phase,
		Tests: []pipeline.Validator{{
			ScriptName: req.Test.ScriptName, WorkflowName: req.Test.WorkflowName, PhaseName: recordedPhaseName(req.Phase, req.Test),
		}},
		DomainName:              req.DomainName,
		RackName:                req.RackName,
		DatacenterNodeIDs:       idsOf(req.Nodes),
		DatacenterNodeHostnames: hostnames,
		ResetAt:                 workflow.Now(ctx),
		CreatedBy:               touchlessEngineIdentity,
	})
}

// runTags joins the pipeline's identity tag with the plan-stated ones.
// The join happens here, not in the planner: plans must be portable across
// pipelines, so only this wrapper stamps whose launch it is
func (r LaunchRequest) runTags(pipelineName string) []string {
	return append([]string{pipelineName}, r.RunTags...)
}

func appendLaunchRequest(call *pipeline.LaunchScreenTestsCall, req LaunchRequest, pipelineName string, maxParallel int, sequence uint64) {
	request := pipeline.LaunchScreenTestRequest{
		Group: req.Group, Phase: req.Phase,
		ScriptName: req.TestScriptName, WorkflowName: req.TestWorkflowName,
		Hostnames: hostnamesOf(req.Nodes), MinLaunchable: req.MinLaunchable,
		Tags: req.runTags(pipelineName), MaxParallelTests: maxParallel,
		WorkflowIDPipelineName: pipelineName, PhaseName: recordedPhaseName(req.Phase, req.suite()),
	}
	if len(req.Invocations) > 0 {
		request.Dispatch = &pipeline.LaunchScreenTestDispatch{
			LaunchSequence:    sequence,
			DatacenterNodeIDs: idsOf(req.Nodes),
			InvocationsKey:    string(req.Phase),
		}
		if call.DispatchInvocations == nil {
			call.DispatchInvocations = map[string][]sharedresultstore.DispatchInvocation{}
		}
		call.DispatchInvocations[string(req.Phase)] = dispatchInvocations(req.Invocations)
	}
	call.Requests = append(call.Requests, request)
}

// BuildManualLaunch reads only the registered launch configuration. Role bindings
// and scheduling prerequisites belong to the automatic tick.
func BuildManualLaunch(encoded []byte, name string, phaseName pipeline.PhaseType, nodes []NodeRef, dynamicTags []string) (*pipeline.LaunchScreenTestsCall, error) {
	var raw map[string]any
	if err := json.Unmarshal(encoded, &raw); err != nil {
		return nil, fmt.Errorf("decode pipeline %q: %w", name, err)
	}
	phases, err := parsePhaseSuites(name, raw)
	if err != nil {
		return nil, err
	}
	spec := pipelineSpec{Name: name, Phases: phases}
	phase, err := spec.phaseByName(phaseName)
	if err != nil {
		return nil, err
	}
	bindings, _, err := optionalDict(raw, "bindings", name)
	if err != nil {
		return nil, err
	}
	parallel, err := launchParallelism(name, bindings)
	if err != nil {
		return nil, err
	}
	floor, err := launchFloor(phase.LaunchMode, len(nodes))
	if err != nil {
		return nil, err
	}
	test := phase.Suite
	action := newLaunchAction(phase.Name, phase.tagUnit(), nodes, test.ScriptName, test.WorkflowName, "manual", floor, int(phase.Stagger/time.Second), nil, test.Tags, test.Invocations)
	req := launchRequestOf(action)
	req.RunTags = append(req.RunTags, dynamicTags...)
	if err := validateLaunchRequest(req); err != nil {
		return nil, err
	}
	call := &pipeline.LaunchScreenTestsCall{StaggerSeconds: action.StaggerSeconds, DispatchSender: "maestro/manual"}
	appendLaunchRequest(call, req, name, parallel, 1)
	return call, nil
}

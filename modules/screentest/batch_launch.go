// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc/panics"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// A serial launch costs a gate activity, a child start and their history
// events per test; a large phase spent most of its tick there. A batch gates
// and starts a whole chunk of tests as independent workflows from one
// activity, so only the requests and their outcomes reach history

const launchScreenTestsActivityName = "launch_screen_tests"

const (
	// launchChunkSize and launchChunkBytes bound one activity call's requests,
	// because both its input and its result land in the caller's history. They
	// also set how many activities a phase schedules, so once a workflow calls
	// LaunchScreenTests a change to either needs a version gate
	launchChunkSize  = 1000
	launchChunkBytes = 256 << 10

	// launchGateTimeout fails a gate that hangs as its own request, so one stuck
	// gate cannot outlast the heartbeat and fail the whole call
	launchGateTimeout = time.Minute
	// launchStartBudget bounds one start, a single frontend request, so a hung
	// start fails its own request instead of outlasting the heartbeat. A test
	// load, a few store reads, gets the same budget for the same reason
	launchStartBudget = 30 * time.Second
	// launchHeartbeatTimeout outlives the longest silent step, one load, one
	// gate or one start
	launchHeartbeatTimeout = 2 * launchGateTimeout
	// launchStaggerSlice keeps a long stagger from starving the heartbeat
	launchStaggerSlice = launchGateTimeout / 2
	// launchQueueBudget is how long a call may wait for a worker; the call is
	// attempted once, so this is the only slack beyond its own run time
	launchQueueBudget = 5 * time.Minute
)

// maxLaunchStaggerSeconds is the largest stagger whose full-chunk call
// timeout, launchScreenTestsTimeout's ScheduleToClose, still fits a
// time.Duration; a larger one wraps the deadline negative and with it the
// stagger itself
const maxLaunchStaggerSeconds = int(((math.MaxInt64-launchQueueBudget)/launchChunkSize - (launchStartBudget + launchGateTimeout + launchStartBudget)) / time.Second)

// launchScreenTestsRetryPolicy attempts a call once: a retry could start a test
// twice, and a failed request waits for the next tick instead
var launchScreenTestsRetryPolicy = temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1})

// launchScreenTestsTimeout sizes a call for every request taking its whole load,
// gate and start budget plus a stagger before each gate. A test loads once per
// call, so counting a load for every request overstates the need, never
// understates it. The heartbeat, not this deadline, is what catches a stuck call
func launchScreenTestsTimeout(requests int, stagger time.Duration) temporalutil.Timeout {
	startToClose := time.Duration(requests) * (launchStartBudget + launchGateTimeout + launchStartBudget + stagger)
	return temporalutil.Timeout{
		StartToClose:     startToClose,
		ScheduleToClose:  startToClose + launchQueueBudget,
		HeartbeatTimeout: launchHeartbeatTimeout,
	}
}

type (
	launchScreenTestsArgs struct {
		// RunID comes from the launching workflow so a contract's identities are
		// those of its run, never of the worker that built it. The send time
		// feeds no identity, so each start stamps its own
		RunID               string
		StaggerSeconds      int
		StartedEarlier      bool
		DispatchSender      string                                            `json:",omitempty"`
		DispatchInvocations map[string][]sharedresultstore.DispatchInvocation `json:",omitempty"`
		Requests            []pipeline.LaunchScreenTestRequest
	}
	launchScreenTestsResult struct {
		Results []pipeline.LaunchScreenTestResult
	}
)

// LaunchScreenTests gates and starts a phase's screen tests, one activity call
// per chunk, and answers every request in request order. Each request fails on
// its own; a call that fails whole answers each of its requests as unknown
func (m *Module) LaunchScreenTests(ctx workflow.Context, call pipeline.LaunchScreenTestsCall) []pipeline.LaunchScreenTestResult {
	results := make([]pipeline.LaunchScreenTestResult, len(call.Requests))
	if call.StaggerSeconds < 1 {
		// workflow IDs carry only a second, so two starts of one test stay apart
		// only by a stagger of at least that
		for i := range results {
			results[i] = erroredLaunch(fmt.Errorf("stagger of %d seconds is below the 1 second that keeps workflow IDs apart; refusing to launch", call.StaggerSeconds))
		}
		return results
	}
	if call.StaggerSeconds > maxLaunchStaggerSeconds {
		for i := range results {
			results[i] = erroredLaunch(fmt.Errorf("stagger of %d seconds is over the %d seconds a call timeout can hold; refusing to launch", call.StaggerSeconds, maxLaunchStaggerSeconds))
		}
		return results
	}
	for i, req := range call.Requests {
		if req.Dispatch != nil {
			if _, ok := call.DispatchInvocations[req.Dispatch.InvocationsKey]; !ok {
				results[i] = erroredLaunch(fmt.Errorf("dispatch launch names invocation set %q the call does not carry; refusing a producer bug", req.Dispatch.InvocationsKey))
			}
		}
	}

	chunks := chunkLaunchRequests(call.Requests, results, call.DispatchInvocations, launchChunkSize, launchChunkBytes)
	startedEarlier := call.StartedEarlier
	runID := workflow.GetInfo(ctx).WorkflowExecution.RunID
	stagger := time.Duration(call.StaggerSeconds) * time.Second
	for _, chunk := range chunks {
		timeout := launchScreenTestsTimeout(len(chunk.requests), stagger)
		out, err := m.launchScreenTestsFn(ctx, launchScreenTestsArgs{
			RunID:               runID,
			StaggerSeconds:      call.StaggerSeconds,
			StartedEarlier:      startedEarlier,
			DispatchSender:      call.DispatchSender,
			DispatchInvocations: chunk.invocations,
			Requests:            chunk.requests,
		},
			temporalutil.WithActivityStartToCloseTimeout(timeout.StartToClose),
			temporalutil.WithActivityScheduleToCloseTimeout(timeout.ScheduleToClose),
		).Get(ctx)
		// a call that answered at all ran its starts, so a malformed answer leaves
		// them as unknown as a failed call does
		if err == nil && (out == nil || len(out.Results) != len(chunk.requests)) {
			got := 0
			if out != nil {
				got = len(out.Results)
			}
			err = fmt.Errorf("launching %d screen tests returned %d results; refusing a producer bug", len(chunk.requests), got)
		}
		if err != nil {
			// a call that failed partway may already have started tests
			startedEarlier = true
		}
		for j, index := range chunk.indexes {
			if err != nil {
				results[index] = unknownLaunch(fmt.Errorf("launch call for %d screen tests: %w", len(chunk.requests), err))
				continue
			}
			results[index] = out.Results[j]
			if kind := out.Results[j].Kind; kind == pipeline.LaunchScreenTestLaunched || kind == pipeline.LaunchScreenTestPartial || kind == pipeline.LaunchScreenTestUnknown {
				startedEarlier = true
			}
		}
	}
	return results
}

// maxLaunchErrorBytes caps one result's error as encoded in the call's result,
// since a can_launch error can embed arbitrary values and a call's results all
// land in the caller's history. JSON can grow a character to six bytes, so the
// cap is on the encoded form: a full chunk of failed requests stays far under
// Temporal's payload limit, and losing the result would turn every start in
// the chunk unknown
const maxLaunchErrorBytes = 1024

func erroredLaunch(err error) pipeline.LaunchScreenTestResult {
	return failedLaunch(pipeline.LaunchScreenTestErrored, err)
}

func unknownLaunch(err error) pipeline.LaunchScreenTestResult {
	return failedLaunch(pipeline.LaunchScreenTestUnknown, err)
}

func failedLaunch(kind pipeline.LaunchScreenTestResultKind, err error) pipeline.LaunchScreenTestResult {
	return pipeline.LaunchScreenTestResult{Kind: kind, Error: capEncodedError(err.Error())}
}

// capEncodedError keeps text whole when its JSON form fits the cap, and
// otherwise keeps the longest leading runes that fit with the marker
func capEncodedError(text string) string {
	const marker = " [truncated]"
	if encodedLen(text) <= maxLaunchErrorBytes {
		return text
	}
	budget := maxLaunchErrorBytes - len(marker)
	var kept strings.Builder
	used := 0
	for _, r := range text {
		width := encodedLen(string(r))
		if used+width > budget {
			break
		}
		kept.WriteRune(r)
		used += width
	}
	return kept.String() + marker
}

// encodedLen is text's length as a JSON string body, without the quotes
func encodedLen(text string) int {
	encoded, err := json.Marshal(text)
	if err != nil {
		return len(text)
	}
	return len(encoded) - 2
}

type launchChunk struct {
	indexes     []int
	requests    []pipeline.LaunchScreenTestRequest
	invocations map[string][]sharedresultstore.DispatchInvocation
}

// chunkLaunchRequests packs the requests not yet answered in results, in
// order, into chunks of at most limit requests and about budget encoded bytes,
// measured the way the recorder measures its writes. An invocation set counts
// once per chunk that names it. A request that cannot be sent is answered in
// results as errored
func chunkLaunchRequests(requests []pipeline.LaunchScreenTestRequest, results []pipeline.LaunchScreenTestResult, invocations map[string][]sharedresultstore.DispatchInvocation, limit, budget int) []launchChunk {
	var chunks []launchChunk
	var current launchChunk
	currentBytes := 0
	closeChunk := func() {
		if len(current.requests) > 0 {
			chunks = append(chunks, current)
		}
		current, currentBytes = launchChunk{}, 0
	}
	for i, req := range requests {
		if results[i].Kind != "" {
			continue
		}
		size, err := encodedLaunchSize(req)
		if err != nil {
			results[i] = erroredLaunch(err)
			continue
		}
		key, keySize := "", 0
		if req.Dispatch != nil {
			key = req.Dispatch.InvocationsKey
			if keySize, err = encodedLaunchSize(map[string][]sharedresultstore.DispatchInvocation{key: invocations[key]}); err != nil {
				results[i] = erroredLaunch(err)
				continue
			}
		}
		if size+keySize > budget {
			results[i] = erroredLaunch(fmt.Errorf("launch request for %s/%s (group %s) encodes to %d bytes, over the %d-byte call budget; refusing to send an oversized payload",
				req.ScriptName, req.WorkflowName, req.Group, size+keySize, budget))
			continue
		}
		cost := func() int {
			if _, carried := current.invocations[key]; carried || req.Dispatch == nil {
				return size
			}
			return size + keySize
		}
		if len(current.requests) == limit || currentBytes+cost() > budget {
			closeChunk()
		}
		currentBytes += cost()
		if req.Dispatch != nil {
			if current.invocations == nil {
				current.invocations = map[string][]sharedresultstore.DispatchInvocation{}
			}
			current.invocations[key] = invocations[key]
		}
		current.indexes = append(current.indexes, i)
		current.requests = append(current.requests, req)
	}
	closeChunk()
	return chunks
}

func encodedLaunchSize(value any) (int, error) {
	encoded, err := json.Marshal(value)
	if err != nil {
		return 0, fmt.Errorf("measure launch payload: %w", err)
	}
	return len(encoded), nil
}

func (sta *screentestActivities) launchScreenTests(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
	m := sta.module
	launcher := &screenTestBatchLauncher{
		loadTest: func(ctx context.Context, scriptName, entrypointName string) (*launchableScreenTest, error) {
			entrypoint, err := m.getRegisteredEntrypoint(ctx, &EntrypointInfoArgs{scriptName: scriptName, entrypointName: entrypointName})
			if err != nil {
				return nil, fmt.Errorf("validation workflow not found: %s: %w", entrypointName, err)
			}
			options, err := screenTestOptionsOf(entrypoint)
			if err != nil {
				return nil, fmt.Errorf("failed to read screen test options: %w", err)
			}
			return &launchableScreenTest{gate: func(ctx context.Context, hostnames []string) ([]string, error) {
				logger := log.With(activity.GetLogger(ctx), "script_name", scriptName, "entrypoint_name", entrypointName)
				return sta.runCanLaunchFn(ctx, logger, entrypoint, hostnames, cancelWhenDone(ctx))
			}, options: options}, nil
		},
		executor:                m.tenantWorkflowExecutor,
		temporalClient:          func(ctx context.Context) client.Client { return activity.GetClient(ctx) },
		taskQueue:               m.Worker.TaskQueue(),
		defaultMaxParallelTests: func() int { return m.config.MaxParallelTests },
		loadTimeout:             launchStartBudget,
		gateTimeout:             launchGateTimeout,
		startTimeout:            launchStartBudget,
		sleep:                   sleepContext,
		now:                     time.Now,
	}
	return launcher.run(ctx, args)
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// cancelWhenDone stops the thread once ctx ends, so a gate past its deadline
// stops running instead of running on beside the next request. It never
// unregisters: gate always ends its context on return, which releases it
func cancelWhenDone(ctx context.Context) scriptrt.ThreadModifier {
	return func(thread *starlark.Thread) {
		context.AfterFunc(ctx, func() { thread.Cancel(ctx.Err().Error()) })
	}
}

// launchableScreenTest is one registered test loaded on the worker
type launchableScreenTest struct {
	gate    func(ctx context.Context, hostnames []string) ([]string, error)
	options *screenTestOptions
}

type screenTestBatchLauncher struct {
	loadTest                func(ctx context.Context, scriptName, entrypointName string) (*launchableScreenTest, error)
	executor                *workflowexec.TenantExecutor
	temporalClient          func(context.Context) client.Client
	taskQueue               string
	defaultMaxParallelTests func() int
	loadTimeout             time.Duration
	gateTimeout             time.Duration
	startTimeout            time.Duration
	sleep                   func(context.Context, time.Duration) error
	now                     func() time.Time
}

type loadedScreenTest struct {
	test *launchableScreenTest
	err  error
}

func (l *screenTestBatchLauncher) run(ctx context.Context, args launchScreenTestsArgs) (*launchScreenTestsResult, error) {
	// a repeat could start a test twice, so a second attempt is refused whatever
	// retry policy the caller sets
	if attempt := activity.GetInfo(ctx).Attempt; attempt > 1 {
		return nil, temporal.NewNonRetryableApplicationError(
			"launch call is attempted once", "LaunchRetried", nil)
	}
	stagger := time.Duration(args.StaggerSeconds) * time.Second
	started := args.StartedEarlier
	loaded := map[[2]string]loadedScreenTest{}
	results := make([]pipeline.LaunchScreenTestResult, 0, len(args.Requests))
	for i, req := range args.Requests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result, err := l.launch(ctx, args, req, loaded, started, stagger)
		if err != nil {
			return nil, err
		}
		// a start that may have happened paces the next like one that did
		if result.Kind == pipeline.LaunchScreenTestLaunched || result.Kind == pipeline.LaunchScreenTestPartial || result.Kind == pipeline.LaunchScreenTestUnknown {
			started = true
		}
		results = append(results, result)
		activity.RecordHeartbeat(ctx, i+1)
	}
	return &launchScreenTestsResult{Results: results}, nil
}

// launch answers one request; its error is reserved for the call's context
// ending, which fails the whole call
func (l *screenTestBatchLauncher) launch(ctx context.Context, args launchScreenTestsArgs, req pipeline.LaunchScreenTestRequest,
	loaded map[[2]string]loadedScreenTest, started bool, stagger time.Duration,
) (pipeline.LaunchScreenTestResult, error) {
	test := req.ScriptName + "/" + req.WorkflowName
	fail := func(format string, a ...any) (pipeline.LaunchScreenTestResult, error) {
		return erroredLaunch(fmt.Errorf("launch %s for group %s: %w", test, req.Group, fmt.Errorf(format, a...))), nil
	}
	if req.ScriptName == "" || req.WorkflowName == "" {
		return fail("script_name and workflow_name are required")
	}
	if req.Phase == "" {
		return fail("the launching phase is required, since workflow IDs carry it")
	}
	if len(req.Tags) == 0 {
		return fail("at least one tag must be specified before launching a screen test")
	}
	if err := validateLaunchShape(req.Tags, len(req.Hostnames), req.MinLaunchable); err != nil {
		return fail("%w", err)
	}
	if req.Dispatch != nil && len(req.Dispatch.DatacenterNodeIDs) != len(req.Hostnames) {
		return fail("dispatch names %d node IDs for %d hostnames; refusing a producer bug", len(req.Dispatch.DatacenterNodeIDs), len(req.Hostnames))
	}
	if req.Dispatch != nil {
		// the contract pairs hostnames with node IDs by position, so a repeated
		// hostname would leave its node ID ambiguous
		seen := make(map[string]bool, len(req.Hostnames))
		for _, hostname := range req.Hostnames {
			if seen[hostname] {
				return fail("dispatch names hostname %q twice; refusing a producer bug", hostname)
			}
			seen[hostname] = true
		}
		// the suite is the run's phase name, and a run without one is no
		// evidence for its phase
		if req.PhaseName == "" {
			return fail("dispatch needs a phase name, the suite recorded on the run")
		}
	}

	entrypointName := createEntrypointName(req.WorkflowName)
	key := [2]string{req.ScriptName, entrypointName}
	entry, ok := loaded[key]
	if !ok {
		// a stalled store read would otherwise outlast the heartbeat and fail the
		// whole call, losing the answers of requests already started. A timed-out
		// load is kept like any failed load, so the test's later requests in this
		// call fail fast instead of each waiting out the budget
		loadCtx, cancel := context.WithTimeout(ctx, l.loadTimeout)
		entry.test, entry.err = l.loadTest(loadCtx, req.ScriptName, entrypointName)
		cancel()
		if ctx.Err() != nil {
			return pipeline.LaunchScreenTestResult{}, ctx.Err()
		}
		if entry.err != nil && errors.Is(loadCtx.Err(), context.DeadlineExceeded) {
			entry.err = fmt.Errorf("loading the test did not finish within %s: %w", l.loadTimeout, entry.err)
		}
		loaded[key] = entry
		activity.RecordHeartbeat(ctx, "loaded "+test)
	}
	if entry.err != nil {
		return fail("%w", entry.err)
	}

	if req.ManualLaunchID != "" {
		opts := entry.test.options
		_, declaresArg := opts.LaunchArgs[sharedresultstore.DispatchContractLaunchArg]
		if declaresArg != (req.Dispatch != nil) || (opts.Contract == ContractDispatch) != declaresArg {
			return fail("pipeline suite and validator dispatch contract disagree")
		}
		if declaresArg && (len(opts.PhaseConfigs) != 1 || opts.PhaseConfigs[0] == nil || opts.PhaseConfigs[0].PhaseType != fixedPhaseTypeSingle) {
			return fail("dispatch requires one single-group validator phase")
		}
	}

	// pacing comes before the gate so the start acts on a verdict no older
	// than the gate itself; whatever the verdict, the wait was owed
	if started && stagger > 0 {
		if err := l.pace(ctx, stagger); err != nil {
			return pipeline.LaunchScreenTestResult{}, err
		}
	}
	activity.RecordHeartbeat(ctx, "gating "+test)
	accepted, err := l.gate(ctx, entry.test, req.Hostnames)
	if ctx.Err() != nil {
		return pipeline.LaunchScreenTestResult{}, ctx.Err()
	}
	if err != nil {
		return fail("execute can-launch gate: %w", err)
	}
	activity.RecordHeartbeat(ctx, "gated "+test)
	// the result reports only a smaller answer, which is lossless only while
	// the answer is drawn from the request
	if err = withinRequest(req.Hostnames, accepted); err != nil {
		return fail("can_launch answer: %w", err)
	}
	var subset []string
	if len(accepted) < len(req.Hostnames) {
		subset = accepted
	}
	if len(accepted) < req.MinLaunchable {
		activity.GetLogger(ctx).Info("screen test launch refused by the can_launch gate",
			"test", test, "group", req.Group, "min_launchable", req.MinLaunchable,
			"requested", len(req.Hostnames), "launchable", accepted)
		return pipeline.LaunchScreenTestResult{Kind: pipeline.LaunchScreenTestRefused, Accepted: subset}, nil
	}

	var overrides map[string]any
	if req.Dispatch != nil {
		var contract string
		if contract, err = dispatchContract(args, req, accepted, l.now()); err != nil {
			return fail("build launch arguments: %w", err)
		}
		overrides = map[string]any{sharedresultstore.DispatchContractLaunchArg: contract}
	}
	launchArgs, err := mergeLaunchArgs(entry.test.options.LaunchArgs, overrides)
	if err != nil {
		return fail("%w", err)
	}
	phaseConfigs := make([]FixedPhaseConfig, 0, len(entry.test.options.PhaseConfigs))
	for _, phaseConfig := range entry.test.options.PhaseConfigs {
		phaseConfigs = append(phaseConfigs, *phaseConfig)
	}
	if req.PhaseName != "" {
		// the dispatch phase name names the run's phase without renaming the shared preset
		if len(phaseConfigs) != 1 {
			return fail("phase name %q needs one registered phase, found %d", req.PhaseName, len(phaseConfigs))
		}
		phaseConfigs[0].PhaseName = req.PhaseName
	}
	options := ScreenTestOptions{
		ScriptName:        req.ScriptName,
		EntrypointName:    entrypointName,
		NodeSelection:     &NodeSelectionConfig{ExplicitNodes: accepted},
		MaxParallelTests:  req.MaxParallelTests,
		FixedPhaseConfigs: phaseConfigs,
		LaunchArgs:        launchArgs,
		Tags:              req.Tags,
		NodeLockMode:      entry.test.options.NodeLockMode,
	}
	// the call reuses one load across its staggered starts, so each start runs
	// the script version that load came from, not one published since
	if entry.test.options.ScriptID != uuid.Nil {
		scriptID := entry.test.options.ScriptID
		options.ScriptID = &scriptID
	}
	if err = completeScreenTestOptions(&options, l.defaultMaxParallelTests); err != nil {
		return fail("%w", err)
	}
	workflowID, err := l.workflowID(ctx, req, entrypointName)
	if err != nil {
		return fail("resolve workflow ID: %w", err)
	}
	startCtx, cancel := context.WithTimeout(ctx, l.startTimeout)
	defer cancel()
	run, err := l.executor.Execute(startCtx, l.temporalClient(ctx), workflowexec.TenantStartRequest{
		ID: workflowexec.LogicalID(workflowID),
		Options: client.StartWorkflowOptions{
			TaskQueue: l.taskQueue,
			Memo: map[string]any{
				MemoKeyScriptName:     options.ScriptName,
				MemoKeyEntrypointName: options.EntrypointName,
			},
			// the SDK otherwise answers a running duplicate with that run, which
			// would report someone else's execution as this launch
			WorkflowExecutionErrorWhenAlreadyStarted: true,
		},
	}, ScreenTestOrchestrationWorkflowName, options)
	if err != nil {
		// the start may have reached the frontend before failing, and an
		// already-started answer may be this start's own retried request
		result := unknownLaunch(fmt.Errorf("launch %s for group %s: start on %d launchable nodes: %w", test, req.Group, len(accepted), err))
		result.WorkflowID = workflowID
		return result, nil
	}
	kind := pipeline.LaunchScreenTestLaunched
	if subset != nil {
		kind = pipeline.LaunchScreenTestPartial
	}
	return pipeline.LaunchScreenTestResult{Kind: kind, Accepted: subset, WorkflowID: run.GetID(), RunID: run.GetRunID()}, nil
}

// dispatchContract targets the gate's accepted nodes, which withinRequest has
// already held to the request, by both names the request planned for them
func dispatchContract(args launchScreenTestsArgs, req pipeline.LaunchScreenTestRequest, accepted []string, sentAt time.Time) (string, error) {
	nodeIDs := make(map[string]string, len(req.Hostnames))
	for i, hostname := range req.Hostnames {
		nodeIDs[hostname] = req.Dispatch.DatacenterNodeIDs[i]
	}
	nodes := make([]sharedresultstore.DispatchNode, len(accepted))
	for i, hostname := range accepted {
		nodes[i] = sharedresultstore.DispatchNode{Hostname: hostname, DatacenterNodeID: nodeIDs[hostname]}
	}
	return sharedresultstore.BuildDispatchContract(sharedresultstore.DispatchContractInput{
		RunID:          cmp.Or(req.ManualLaunchID, args.RunID),
		LaunchSequence: req.Dispatch.LaunchSequence,
		SentAt:         sentAt,
		SuiteName:      req.PhaseName,
		Sender:         args.DispatchSender,
		Nodes:          nodes,
		Invocations:    args.DispatchInvocations[req.Dispatch.InvocationsKey],
	})
}

// workflowID names a start in the serial path's formats: tenant scope before
// the clamp, so the clamp's hash covers the prefix. The name carries only a
// second. Every request after a phase's first start waits out its stagger,
// which LaunchScreenTests holds to at least a second, between the previous
// start and this clock read; that wait is what keeps two starts of one test
// in one phase apart. The stagger does not carry from one phase's call to the
// next, so an ID that does not name a suite, which belongs to one phase,
// names the launching phase instead. A collision still fails at start
func (l *screenTestBatchLauncher) workflowID(ctx context.Context, req pipeline.LaunchScreenTestRequest, entrypointName string) (string, error) {
	naming := screenTestWorkflowNaming{Prefix: req.ScriptName + "-" + string(req.Phase)}
	if req.WorkflowIDPipelineName != "" {
		naming = screenTestWorkflowNaming{PipelineName: req.WorkflowIDPipelineName, PhaseName: cmp.Or(req.PhaseName, string(req.Phase))}
	}
	logical := generateScreenTestWorkflowIDWithTimestamp(naming, req.ScriptName, entrypointName, func() int64 { return l.now().Unix() })
	if req.ManualLaunchID != "" {
		logical += "-" + req.ManualLaunchID
	}
	workflowID, err := l.executor.ResolveID(ctx, workflowexec.LogicalID(logical))
	if err != nil {
		return "", err
	}
	return ClampWorkflowID(workflowID, MaxWorkflowIDLength), nil
}

func withinRequest(requested, accepted []string) error {
	unanswered := make(map[string]bool, len(requested))
	for _, hostname := range requested {
		unanswered[hostname] = true
	}
	for _, hostname := range accepted {
		if !unanswered[hostname] {
			return fmt.Errorf("names hostname %q twice or without it being requested", hostname)
		}
		unanswered[hostname] = false
	}
	return nil
}

// gate runs the test's can_launch under the serial path's deadline. The
// deadline cancels the starlark thread, but a context-unaware builtin it is
// inside runs on, so the answer is not waited for past the deadline
func (l *screenTestBatchLauncher) gate(ctx context.Context, test *launchableScreenTest, hostnames []string) ([]string, error) {
	type verdict struct {
		hostnames []string
		err       error
	}
	gateCtx, cancel := context.WithTimeout(ctx, l.gateTimeout)
	defer cancel()
	answered := make(chan verdict, 1)
	go func() {
		// Temporal recovers a panic only on the activity's own goroutine, so one
		// here would take the worker down with it
		var v verdict
		if recovered := panics.Try(func() { v.hostnames, v.err = test.gate(gateCtx, hostnames) }); recovered != nil {
			v = verdict{err: recovered.AsError()}
		}
		answered <- v
	}()
	select {
	case v := <-answered:
		return v.hostnames, v.err
	case <-gateCtx.Done():
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("can_launch did not answer within %s", l.gateTimeout)
	}
}

func (l *screenTestBatchLauncher) pace(ctx context.Context, stagger time.Duration) error {
	for stagger > 0 {
		step := min(stagger, launchStaggerSlice)
		if err := l.sleep(ctx, step); err != nil {
			return fmt.Errorf("stagger before a launch: %w", err)
		}
		activity.RecordHeartbeat(ctx, "pacing")
		stagger -= step
	}
	return nil
}

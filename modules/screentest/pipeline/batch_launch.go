// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import "github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/sharedresultstore"

// The batch launch contract lives here because the touchless engine builds
// these calls and reads their results but cannot import the screentest package

// LaunchScreenTestResultKind is a batch request's outcome
type LaunchScreenTestResultKind string

const (
	// LaunchScreenTestLaunched started the test on every requested node
	LaunchScreenTestLaunched LaunchScreenTestResultKind = "launched"
	// LaunchScreenTestPartial started the test on the gate's accepted subset,
	// which met the request's floor
	LaunchScreenTestPartial LaunchScreenTestResultKind = "partial"
	// LaunchScreenTestRefused is the gate's verdict below the floor, not an error
	LaunchScreenTestRefused LaunchScreenTestResultKind = "refused"
	// LaunchScreenTestErrored started nothing: the request was refused before
	// its start was sent
	LaunchScreenTestErrored LaunchScreenTestResultKind = "errored"
	// LaunchScreenTestUnknown may have started the test: its start failed after
	// it may have reached the frontend, or its whole call failed or answered
	// unusably. Treating it as nothing started risks launching the test twice
	LaunchScreenTestUnknown LaunchScreenTestResultKind = "unknown"
)

// LaunchScreenTestRequest is one gated launch. It carries identifiers only:
// the test's registered options are loaded on the worker
type LaunchScreenTestRequest struct {
	// ManualLaunchID distinguishes independent operator calls in the same second.
	ManualLaunchID string `json:",omitempty"`

	// Group names the request in errors and logs; it plays no part in the launch
	Group string
	// Phase is the pipeline phase launching the request, required on every
	// request. Phases launch in separate calls whose stagger does not carry
	// from one to the next, so a workflow ID that does not already name a suite
	// carries the phase to keep two phases' starts in one second apart
	Phase         PhaseType
	ScriptName    string
	WorkflowName  string
	Hostnames     []string
	MinLaunchable int
	Tags          []string
	// MaxParallelTests at zero takes the module default
	MaxParallelTests int
	// PhaseName names the run's single phase for dispatch launches: the suite,
	// recorded on the run. It is not the pipeline phase, which is Phase
	PhaseName string
	// WorkflowIDPipelineName selects the suite-aware workflow ID format
	WorkflowIDPipelineName string
	Dispatch               *LaunchScreenTestDispatch `json:",omitempty"`
}

// LaunchScreenTestDispatch is what a dispatch launch adds to its request; the
// contract itself is built on the worker from the gate's accepted nodes
type LaunchScreenTestDispatch struct {
	LaunchSequence uint64
	// DatacenterNodeIDs pairs with the request's Hostnames by position
	DatacenterNodeIDs []string
	// InvocationsKey names the call's invocation set, so a suite's invocations
	// cross history once per call rather than once per group
	InvocationsKey string
}

// LaunchScreenTestsCall is one phase's batch of launches
type LaunchScreenTestsCall struct {
	StaggerSeconds int
	// StartedEarlier says a test already started earlier in this phase, so this
	// call waits a full stagger before its first start
	StartedEarlier bool
	// DispatchSender names who sends this call's dispatch contracts
	DispatchSender string
	// DispatchInvocations holds each invocation set the requests name
	DispatchInvocations map[string][]sharedresultstore.DispatchInvocation
	Requests            []LaunchScreenTestRequest
}

// LaunchScreenTestResult answers one request
type LaunchScreenTestResult struct {
	Kind LaunchScreenTestResultKind
	// Accepted is the gate's answer when it is smaller than the request, on a
	// refused, partial or launched result only; other kinds leave it empty, so
	// a caller takes every requested node as possibly under test
	Accepted []string `json:",omitempty"`
	// WorkflowID is the execution started, or for an unknown start the ID it
	// attempted, which an already-started answer means another run holds. It
	// is empty when the whole call failed, since no start's ID came back
	WorkflowID string `json:",omitempty"`
	// RunID is set only for a start that happened
	RunID string `json:",omitempty"`
	Error string `json:",omitempty"`
}

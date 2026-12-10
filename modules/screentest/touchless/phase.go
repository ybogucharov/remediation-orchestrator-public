// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Judgments a phase answers from its own record alone; anything reading
// across phases belongs to the loaded spec or the graph
package touchless

import (
	"slices"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
)

// groupingUnit and passMechanism are deliberately package-local: the
// phase registry carries no equivalent vocabulary — its ScopeLevel answers a
// different question than where a phase's cohorts form

// groupingUnit is a level members gather at: grouping.unit for who is
// judged together, launch.unit for who is dispatched together. A unit is
// listed only once the engine gives it behavior: a constant without one would
// let specs declare it and silently get domain semantics
type groupingUnit string

const (
	groupingUnitNode   groupingUnit = "node"
	groupingUnitRack   groupingUnit = "rack"
	groupingUnitDomain groupingUnit = "domain"
)

// finerThan says the unit spans strictly fewer places than other
func (u groupingUnit) finerThan(other groupingUnit) bool {
	return slices.Index(unitsFineToCoarse, u) < slices.Index(unitsFineToCoarse, other)
}

// unitsFineToCoarse orders the units so a launch unit can be checked against
// its grouping unit; a new unit takes its place in the order
var unitsFineToCoarse = []groupingUnit{groupingUnitNode, groupingUnitRack, groupingUnitDomain}

// passMechanism is the declared mechanism a passing edge uses —
// declared in the spec and verified against the phases' roles, never derived
// at runtime. Spec vocabulary like its siblings: the parse admits it here,
// graph validation and routing each meet it with a fail-closed switch
type passMechanism string

const (
	// passMechanismHistory advances the node by the recorded pass alone: the
	// next phase runs in the same placement, nothing moves
	passMechanismHistory passMechanism = "history"
	// passMechanismMove relocates the node to the next phase's placement
	passMechanismMove passMechanism = "move"
)

// phaseSpec is the subset of a spec phase the Go layer reads. The role and
// move fields sit dormant on specs that never relocate nodes (a single-role
// pipeline, or a platform where placement never changes): every edge declares
// history, NextPhaseRole equals Role, and no move is ever emitted
type phaseSpec struct {
	Name pipeline.PhaseType
	// Role is a spec-side placement name (e.g. "screening"); each cluster's
	// config binds it to whatever addresses placement there — a reservation,
	// a label set, a tenant scope
	Role         string
	GroupingUnit groupingUnit
	// MinNodes is the quorum a group needs to launch. MaxTestRuns is how many
	// total attempts a node gets at this phase before its evidence is settled
	MinNodes    int
	MaxTestRuns int
	// LaunchUnit is who is dispatched together in one run; it never changes a
	// verdict, a wait or a hold, and is never finer than GroupingUnit
	LaunchUnit groupingUnit
	// LaunchCombine is how many launch units one dispatch joins; 1 dispatches
	// each alone
	LaunchCombine int
	// LaunchMode is the phase's partial-cohort launch semantics
	LaunchMode pipeline.LaunchMode
	Stagger    time.Duration
	// OnPassTo and OnPassMechanism describe the passing edge; OnPassToGraduationRole is set
	// instead when the phase is terminal. A via-move pass edge's destination is
	// NextPhaseRole, never OnPassToGraduationRole
	OnPassTo               pipeline.PhaseType
	OnPassMechanism        passMechanism
	OnPassToGraduationRole string
	// OnPassFitnessPolicy names the kept policy a domain's fitness is decided
	// under each time the phase moves any of its nodes out through the
	// terminal role; nil asks for no decision
	OnPassFitnessPolicy *fitnessPolicyRef
	// PrerequisitePhase is the phase upstream of this one on the passing
	// edge, resolved at load from the inverted edges; empty on the entry phase
	PrerequisitePhase pipeline.PhaseType
	// NextPhaseRole is the role the next phase holds. It is resolved
	// once, when the whole spec is loaded, because a single phase dict cannot
	// know it and re-deriving it at every routing decision would mean carrying
	// the whole phase list into a per-node function
	NextPhaseRole string
	// Suite is the phase's one suite (e.g. "suite": "mnst"), resolved from
	// its name once at load, the same way NextPhaseRole is, since suite
	// coverage is already a load-time refusal. One suite runs at one phase:
	// evidence reads carry no pipeline phase, so a suite at two phases would
	// read one evidence set
	Suite suite
	// OnFailEdges maps a failure granularity to the edge a failing node
	// takes. An absent entry means the node is held rather than routed,
	// which is why routing is spec data and not an engine rule
	OnFailEdges map[string]onFailEdge
}

// onFailEdge is one declared failure route: the destination role, and —
// when awaited — the authored meaning of the node's return. OnReturn lives
// on the edge because the routed phase is what a return re-owes; the
// destination's hold_policy entry keeps only the wait
type onFailEdge struct {
	ToRole   string
	OnReturn returnPolicy
}

// fitnessPolicyRef names a fitness policy kept in the shared result store. A
// decision cites the exact version it applied, so both halves are required
type fitnessPolicyRef struct {
	PolicyID      string
	PolicyVersion string
}

// Terminal reports whether passing this phase leaves the pipeline. Failure
// routing is on_fail data, not terminality — a node can exit unhealthy
// through on_fail at any phase
func (p phaseSpec) Terminal() bool {
	return p.OnPassToGraduationRole != ""
}

// destinationRoleOnPass returns the role a passing node leaves for:
// the declared exit on a terminal phase, the next phase's role otherwise
func (p phaseSpec) destinationRoleOnPass() string {
	if p.Terminal() {
		return p.OnPassToGraduationRole
	}
	return p.NextPhaseRole
}

// nodeFailEdge is the on_fail edge a failing node takes, when the phase declares one
func (p phaseSpec) nodeFailEdge() (onFailEdge, bool) {
	edge, ok := p.OnFailEdges[string(groupingUnitNode)]
	return edge, ok
}

func (p phaseSpec) tagUnit() groupingUnit {
	if p.LaunchCombine > 1 {
		return groupingUnitDomain
	}
	return p.LaunchUnit
}

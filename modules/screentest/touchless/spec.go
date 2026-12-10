// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The typed boundary where a spec's phase dicts become Go. The spec crosses
// from Starlark as dicts so the vocabulary can grow without changing every
// signature; this is where it becomes typed, once, and where malformed input
// surfaces as a named error rather than a zero value that quietly changes
// behavior
package touchless

import (
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
	v3 "github.com/dsx-ai-factory/remediation-orchestrator/validation/schemas/3.0.0"
)

var (
	rootSpecKeys       = []string{"name", "suites", "phases", "hold_policy", "bindings"}
	suiteKeys          = []string{"script_name", "workflow_name", "advisory_on_failure", "tags", "invocations"}
	invocationKeys     = []string{"test_entry_point", "criteria"}
	testEntryPointKeys = []string{"reference", "test_type"}
	// metric and resolved_from stay out: a criterion going down in a dispatch
	// names its metric, and only the framework can say which bar applied
	criterionKeys       = []string{"criterion_id", "metric_name", "operation", "limit", "min", "max", "level", "source", "version"}
	criterionOperations = []string{
		v3.OperationGE, v3.OperationLE, v3.OperationGT, v3.OperationLT,
		v3.OperationEQ, v3.OperationNE, v3.OperationIN, v3.OperationOU,
	}
	criterionLevels = []string{v3.LevelBlocking, v3.LevelWarning, v3.LevelInfo}
)

// parsePipelineSpec reads and validates the whole spec, one named stage per
// step. platform is the wired cluster's choice, whose registry entry parses
// the spec's platform block; identity is not resolved here, so a spec loads
// without a registered identity
func parsePipelineSpec(raw map[string]any, platform string) (*pipelineSpec, error) {
	if err := rejectUnknownKeys(raw, rootSpecKeys, "pipeline spec"); err != nil {
		return nil, err
	}
	name, ok := raw["name"].(string)
	if !ok || strings.TrimSpace(name) == "" {
		// a wrong-typed value is a typo, not an omission: reading it as "no
		// name" would point the author at a key the spec does declare
		if value, declared := raw["name"]; declared && !ok {
			return nil, fmt.Errorf("pipeline spec name must be a string, got %T", value)
		}
		return nil, fmt.Errorf("pipeline spec declares no name; the name is the pipeline's identity")
	}
	if !specNamePattern.MatchString(name) {
		return nil, fmt.Errorf("pipeline spec name %q is not a legal identity; must match %s", name, specNamePattern)
	}
	// the name is also the tag every run the pipeline launches carries, so a
	// name longer than a run tag fails at load rather than at a launch
	if len(name) > specNameMaxLength {
		return nil, fmt.Errorf("pipeline spec name %q is %d characters; the name is its runs' tag, which holds at most %d", name, len(name), specNameMaxLength)
	}
	spec := &pipelineSpec{Name: name}
	var err error
	if spec.encoded, err = pipeline.EncodeSpec(raw); err != nil {
		return nil, err
	}
	if spec.Phases, err = parsePhaseSuites(name, raw); err != nil {
		return nil, err
	}
	prerequisites, err := invertEdges(spec.Phases)
	if err != nil {
		return nil, err
	}
	var failureDestinations map[string]bool
	if spec.roles, failureDestinations, err = deriveRoles(spec.Name, spec.Phases); err != nil {
		return nil, err
	}
	if err = assignPrerequisites(spec.Phases, prerequisites); err != nil {
		return nil, err
	}
	if spec.Phases, err = resolveNextPhaseRoles(spec.Phases); err != nil {
		return nil, err
	}
	if err = validateDeclaredPassMechanisms(spec.Phases); err != nil {
		return nil, err
	}
	if err = parseHoldPolicy(raw, spec, failureDestinations); err != nil {
		return nil, err
	}
	if err = validateReturnPolicies(spec); err != nil {
		return nil, err
	}
	// the walk root is spec structure, so its uniqueness is a load question:
	// several independent chains would make every node's owed phase ambiguous
	if _, err = spec.entryPhase(); err != nil {
		return nil, err
	}
	// bindings parse last: coverage validates against the role set every
	// earlier step derived
	if spec.bindings, err = parseBindings(raw, spec, platform); err != nil {
		return nil, err
	}
	return spec, nil
}

func parsePhaseSuites(name string, raw map[string]any) ([]phaseSpec, error) {
	suitesByName, err := parseSuites(name, raw)
	if err != nil {
		return nil, err
	}
	phases, phaseSuiteNames, err := parsePhases(name, raw)
	if err != nil {
		return nil, err
	}
	if err = validateSuiteCoverage(name, phases, phaseSuiteNames, suitesByName); err != nil {
		return nil, err
	}
	return resolveSuites(phases, phaseSuiteNames, suitesByName), nil
}

// parseSuites reads the declared suites, each resolved to its one test
// entry, keys normalised like the phases' suite references so a reference
// resolves in any case
//
//workflowcheck:ignore iterates sorted suite names; no order is observable in the result
func parseSuites(name string, raw map[string]any) (map[string]suite, error) {
	rawSuites, ok := raw["suites"].(map[string]any)
	if !ok {
		// a wrong-typed value is a typo, not an omission: reading it as "no
		// suites" would point the author at a key the spec does declare
		if value, declared := raw["suites"]; declared {
			return nil, fmt.Errorf("pipeline spec %s: suites must be a dict of suite names to test dicts, got %T", name, value)
		}
		return nil, fmt.Errorf("pipeline spec %s declares no suites; phases have nothing to run", name)
	}
	if len(rawSuites) == 0 {
		return nil, fmt.Errorf("pipeline spec %s declares no suites; phases have nothing to run", name)
	}
	suitesByName := map[string]suite{}
	// sorted so a replay surfaces the same first error as the original run
	suiteNames := make([]string, 0, len(rawSuites))
	for suiteName := range rawSuites {
		suiteNames = append(suiteNames, suiteName)
	}
	slices.Sort(suiteNames)
	for _, suiteName := range suiteNames {
		// stored normalised, like the phase references: a padded or
		// differently cased key would otherwise declare a suite no reference resolves
		trimmed := strings.TrimSpace(suiteName)
		if trimmed == "" {
			return nil, fmt.Errorf("pipeline spec %s declares a suite with an empty name", name)
		}
		test, err := parseSuite(name, trimmed, rawSuites[suiteName])
		if err != nil {
			return nil, err
		}
		key := string(pipeline.NormalizePhaseToken(trimmed))
		if _, taken := suitesByName[key]; taken {
			return nil, fmt.Errorf("pipeline spec %s declares suite %q twice", name, key)
		}
		suitesByName[key] = test
	}
	return suitesByName, nil
}

// parsePhases reads each phase dict into its typed spec, in declaration order,
// beside the suite name each phase runs; the names only matter until load
// resolves them into the phase's Suite
func parsePhases(name string, raw map[string]any) ([]phaseSpec, []string, error) {
	rawPhases, ok := raw["phases"].([]any)
	if !ok || len(rawPhases) == 0 {
		// a wrong-typed value is a typo, not an omission: reading it as "no
		// phases" would point the author at a key the spec does declare
		if value, declared := raw["phases"]; declared && !ok {
			return nil, nil, fmt.Errorf("pipeline spec %s: phases must be a list of phase dicts, got %T", name, value)
		}
		return nil, nil, fmt.Errorf("pipeline spec %s declares no phases", name)
	}
	phases := make([]phaseSpec, 0, len(rawPhases))
	phaseSuiteNames := make([]string, 0, len(rawPhases))
	for _, rawPhase := range rawPhases {
		dict, ok := rawPhase.(map[string]any)
		if !ok {
			return nil, nil, fmt.Errorf("pipeline spec %s carries a phase that is not a dict", name)
		}
		phase, suiteName, err := parsePhaseSpec(dict)
		if err != nil {
			return nil, nil, err
		}
		phases = append(phases, phase)
		phaseSuiteNames = append(phaseSuiteNames, suiteName)
	}
	return phases, phaseSuiteNames, nil
}

// validateSuiteCoverage cross-checks the phases' suite references
// (phaseSuiteNames, parallel to phases) against the declared suites: every
// reference resolves, no suite runs at two phases, a non-dispatch suite has
// its validator to itself, and no declared suite goes unconsumed
//
//workflowcheck:ignore iterates sorted suite names; no order is observable in the result
func validateSuiteCoverage(name string, phases []phaseSpec, phaseSuiteNames []string, suitesByName map[string]suite) error {
	consumed := map[string]pipeline.PhaseType{}
	// A dispatch suite's runs record its phase's name, so dispatch suites
	// sharing a validator read apart. A non-dispatch suite reads its
	// validator with no phase filter, so any other suite on that validator,
	// dispatch or not, would leak into its evidence.
	type validatorUse struct {
		suiteName string
		dispatch  bool
	}
	type validatorKey struct{ script, workflow string }
	validatorUses := map[validatorKey]validatorUse{}
	for i, phase := range phases {
		suiteName := phaseSuiteNames[i]
		s, declared := suitesByName[suiteName]
		if !declared {
			return fmt.Errorf("phase %s names suite %q, which the spec does not declare", phase.Name, suiteName)
		}
		// A suite name does not distinguish two phases using that same
		// suite; they would still share one evidence set.
		if owner, taken := consumed[suiteName]; taken && owner != phase.Name {
			return fmt.Errorf("suite %q runs at both %s and %s; evidence reads cannot tell the phases apart", suiteName, owner, phase.Name)
		}
		consumed[suiteName] = phase.Name
		dispatch := len(s.Invocations) > 0
		validator := validatorKey{s.ScriptName, testnames.NormalizeTestWorkflowName(s.WorkflowName)}
		if use, taken := validatorUses[validator]; taken && (!use.dispatch || !dispatch) {
			return fmt.Errorf("suites %q and %q both run validator %s/%s; a non-dispatch suite needs its validator to itself, since its evidence reads cannot tell the suites apart", use.suiteName, suiteName, validator.script, validator.workflow)
		}
		validatorUses[validator] = validatorUse{suiteName: suiteName, dispatch: dispatch}
	}
	// an unconsumed suite is drift: it reads as coverage the pipeline does
	// not actually run
	for _, suiteName := range slices.Sorted(maps.Keys(suitesByName)) {
		if _, ok := consumed[suiteName]; !ok {
			return fmt.Errorf("pipeline spec %s declares suite %q, which no phase runs", name, suiteName)
		}
	}
	return nil
}

// phaseSuiteRef reads the one suite a phase runs, normalised like the suite
// keys so the reference resolves in any case. Several tests on one validator
// are one dispatch suite's invocations and different validators are separate
// phases, so a phase never needs a second suite
func phaseSuiteRef(raw map[string]any, phase pipeline.PhaseType) (string, error) {
	value, hasSuite := raw["suite"]
	// a phase exists to run its suite; without one, every tick would fail at
	// the fold instead of the spec failing once at load
	if !hasSuite {
		return "", fmt.Errorf("phase %q names no suite", phase)
	}
	text, ok := value.(string)
	if !ok {
		return "", fmt.Errorf("phase %q: suite must be a string, got %T", phase, value)
	}
	name := strings.TrimSpace(text)
	if name == "" {
		return "", fmt.Errorf("phase %q: suite is empty; name the suite the phase runs", phase)
	}
	return string(pipeline.NormalizePhaseToken(name)), nil
}

// assignPrerequisites writes each phase's owed upstream phase from the
// inverted edges. The readiness gate accounts exactly one prerequisite; a
// merge is legal graph vocabulary that no gate can judge yet, so it is
// refused at load rather than silently judged on one arm
func assignPrerequisites(phases []phaseSpec, prerequisites map[pipeline.PhaseType][]pipeline.PhaseType) error {
	for i := range phases {
		owed := prerequisites[phases[i].Name]
		if len(owed) > 1 {
			return fmt.Errorf("phase %s is owed by %d phases (%v); the readiness gate accounts one prerequisite", phases[i].Name, len(owed), owed)
		}
		if len(owed) == 1 {
			phases[i].PrerequisitePhase = owed[0]
		}
	}
	return nil
}

// the known keys of each spec dict, one list per nesting level; a key a parse
// reads must be listed here or rejectUnknownKeys refuses the spec
var (
	phaseSpecKeys = []string{
		"name", "role", "suite", "grouping", "min_nodes", "max_test_runs",
		"launch", "stagger_seconds", "on_pass", "on_fail",
	}
	groupingKeys      = []string{"unit"}
	launchKeys        = []string{"unit", "mode", "combine"}
	onPassKeys        = []string{"to", "via", "to_role", "fitness_policy"}
	fitnessPolicyKeys = []string{"policy_id", "policy_version"}
	onFailEntryKeys   = []string{"to_role", "on_return"}
)

// specNamePattern is deliberately a subset of what run tags accept, so a
// legal spec name can never compose an illegal tag
var specNamePattern = regexp.MustCompile(`^[A-Za-z0-9_.\-]+$`)

// specNameMaxLength mirrors screentest's run-tag limit (tagMaxLength), which
// touchless cannot import; the spec name is its runs' tag, so the two must agree
const specNameMaxLength = 128

// onFailGranularities is the closed set of on_fail levels the parse admits;
// the sync test ranges it so an admitted level cannot silently read unrouted
var onFailGranularities = []groupingUnit{groupingUnitNode}

// parsePhaseSpec reads a phase dict from the spec. A missing optional key gets
// its default; a key present with the wrong type is an error — a typo in a
// spec must never be read as "use the default".
//
//workflowcheck:ignore ranges a spec dict to populate named fields; no order is observable in the result
func parsePhaseSpec(raw map[string]any) (phaseSpec, string, error) {
	spec := phaseSpec{
		GroupingUnit:  groupingUnitDomain,
		LaunchCombine: 1,
		OnFailEdges:   map[string]onFailEdge{},
	}

	// a misspelled key would otherwise read as absent and silently take the
	// default — the exact failure the wrong-type checks below exist to prevent.
	// The name is read best-effort first so the error can say which phase dict
	// carries the typo; real name validation follows
	context := "phase spec"
	if name, ok := raw["name"].(string); ok && strings.TrimSpace(name) != "" {
		context = fmt.Sprintf("phase %q", pipeline.NormalizePhaseToken(name))
	}
	// refused by name rather than as an unknown key, so the error says where
	// the partial-cohort mode is declared now
	if _, moved := raw["launch_mode"]; moved {
		return spec, "", fmt.Errorf("%s: launch_mode moved to launch.mode", context)
	}
	if err := rejectUnknownKeys(raw, phaseSpecKeys, context); err != nil {
		return spec, "", err
	}

	if value, present := raw["name"]; present {
		text, ok := value.(string)
		if !ok {
			return spec, "", fmt.Errorf("phase spec field name must be a string, got %T", value)
		}
		spec.Name = pipeline.NormalizePhaseToken(text)
	}
	if spec.Name == "" {
		return spec, "", fmt.Errorf("phase spec is missing required field name")
	}
	if spec.Name == pipeline.PhaseNone {
		return spec, "", fmt.Errorf("phase name %q is reserved as the universal no-phase value", spec.Name)
	}
	// the store refuses every transition naming a phase it cannot hold, so a
	// name it would refuse fails here at load instead of at the first write
	if !spec.Name.Valid() {
		return spec, "", fmt.Errorf("phase name %q must use only letters, digits and '_'", spec.Name)
	}
	role, rolePresent, err := optionalString(raw, "role", spec.Name)
	if err != nil {
		return spec, "", err
	}
	if !rolePresent {
		return spec, "", fmt.Errorf("phase %q: missing required field role", spec.Name)
	}
	spec.Role = strings.TrimSpace(role)
	// present-but-empty is its own story, like every sibling key: absence asks
	// for the key, emptiness says the authored value carries no name
	if spec.Role == "" {
		return spec, "", fmt.Errorf("phase %q: role is empty; name the role", spec.Name)
	}

	suiteName, err := phaseSuiteRef(raw, spec.Name)
	if err != nil {
		return spec, "", err
	}
	if spec.MinNodes, err = intOr(raw, "min_nodes", 1, spec.Name); err != nil {
		return spec, "", err
	}
	if spec.MaxTestRuns, err = intOr(raw, "max_test_runs", 1, spec.Name); err != nil {
		return spec, "", err
	}
	staggerSeconds, err := intOr(raw, "stagger_seconds", 1, spec.Name)
	if err != nil {
		return spec, "", err
	}
	if !fitsWholeSeconds(staggerSeconds) {
		return spec, "", fmt.Errorf("phase %q: stagger_seconds %d does not fit in a duration; the magnitude cap is %d", spec.Name, staggerSeconds, maxWholeSeconds)
	}
	spec.Stagger = time.Duration(staggerSeconds) * time.Second

	grouping, groupingPresent, groupingErr := optionalDict(raw, "grouping", fmt.Sprintf("phase %q", spec.Name))
	if groupingErr != nil {
		return spec, "", groupingErr
	}
	if groupingPresent {
		if err = rejectUnknownKeys(grouping, groupingKeys, fmt.Sprintf("phase %q: grouping", spec.Name)); err != nil {
			return spec, "", err
		}
		unit, present, unitErr := parseUnit(grouping, "grouping", spec.Name)
		if unitErr != nil {
			return spec, "", unitErr
		}
		if present {
			spec.GroupingUnit = unit
		}
	}

	launch, launchPresent, launchErr := optionalDict(raw, "launch", fmt.Sprintf("phase %q", spec.Name))
	if launchErr != nil {
		return spec, "", launchErr
	}
	if !launchPresent {
		return spec, "", fmt.Errorf("phase %q: missing required launch; launch.unit names who is dispatched together in one run (%s)", spec.Name, joinTokens(unitsFineToCoarse))
	}
	if err = rejectUnknownKeys(launch, launchKeys, fmt.Sprintf("phase %q: launch", spec.Name)); err != nil {
		return spec, "", err
	}
	launchUnit, launchUnitPresent, err := parseUnit(launch, "launch", spec.Name)
	if err != nil {
		return spec, "", err
	}
	if !launchUnitPresent {
		return spec, "", fmt.Errorf("phase %q: launch.unit is required; name who is dispatched together in one run (%s)", spec.Name, joinTokens(unitsFineToCoarse))
	}
	spec.LaunchUnit = launchUnit
	// an omitted launch.mode keeps current behavior, like every spec knob
	spec.LaunchMode = pipeline.LaunchModeAllOrNothing
	mode, present, err := optionalString(launch, "mode", spec.Name)
	if err != nil {
		return spec, "", err
	}
	switch {
	case !present:
	case !pipeline.LaunchMode(mode).Valid():
		return spec, "", fmt.Errorf("phase %q: launch.mode %q must be %q or %q", spec.Name, mode, pipeline.LaunchModeAllOrNothing, pipeline.LaunchModeAvailable)
	default:
		spec.LaunchMode = pipeline.LaunchMode(mode)
	}
	if _, present := launch["combine"]; present {
		if spec.LaunchCombine, err = intOr(launch, "combine", 1, spec.Name); err != nil {
			return spec, "", err
		}
		if spec.LaunchCombine < 2 {
			return spec, "", fmt.Errorf("phase %q: launch.combine %d must be at least 2; omit it to dispatch each launch unit alone", spec.Name, spec.LaunchCombine)
		}
	}
	// a group split across two dispatches would wait, hold and rerun as one
	// while its members run apart, so no verdict could speak for the group
	if spec.LaunchUnit.finerThan(spec.GroupingUnit) {
		return spec, "", fmt.Errorf("phase %q: launch.unit %s is finer than grouping.unit %s; members judged together must launch together", spec.Name, spec.LaunchUnit, spec.GroupingUnit)
	}

	// a group-scoped phase must declare its quorum: defaulting an omitted
	// min_nodes would let the group launch on a single node, which is never
	// what a group-scoped test is written for
	if spec.GroupingUnit != groupingUnitNode {
		if _, present := raw["min_nodes"]; !present {
			return spec, "", fmt.Errorf("phase %q: %s-grouped phases must declare min_nodes explicitly", spec.Name, spec.GroupingUnit)
		}
	}
	if spec.MinNodes < 1 {
		return spec, "", fmt.Errorf("phase %q: min_nodes must be at least 1, got %d", spec.Name, spec.MinNodes)
	}
	// combining composes launch units; a lone node has no combine semantics
	// defined yet, so it is rejected rather than guessed at
	if spec.LaunchCombine > 1 && spec.LaunchUnit == groupingUnitNode {
		return spec, "", fmt.Errorf("phase %q: launch.combine is not defined for a node launch unit", spec.Name)
	}
	// a quorum above 1 on a per-node phase can never be met by its group of
	// one, so every group would silently wait forever
	if spec.GroupingUnit == groupingUnitNode && spec.MinNodes > 1 {
		return spec, "", fmt.Errorf("phase %q: min_nodes %d is impossible on a node-grouped phase", spec.Name, spec.MinNodes)
	}
	if spec.MaxTestRuns < 1 {
		return spec, "", fmt.Errorf("phase %q: max_test_runs must be at least 1, got %d", spec.Name, spec.MaxTestRuns)
	}
	// launches staggered by less than a second can mint duplicate Temporal workflow IDs
	if spec.Stagger < time.Second {
		return spec, "", fmt.Errorf("phase %q: stagger_seconds must be at least 1, got %d", spec.Name, int64(spec.Stagger/time.Second))
	}

	onPass, onPassPresent, onPassErr := optionalDict(raw, "on_pass", fmt.Sprintf("phase %q", spec.Name))
	if onPassErr != nil {
		return spec, "", onPassErr
	}
	if onPassPresent {
		if err := rejectUnknownKeys(onPass, onPassKeys, fmt.Sprintf("phase %q: on_pass", spec.Name)); err != nil {
			return spec, "", err
		}
		to, toPresent, err := optionalString(onPass, "to", spec.Name)
		if err != nil {
			return spec, "", err
		}
		// an authored key must name its value: reading an empty destination
		// as "the key was never written" would let a templating slip
		// silently rewrite a graduation edge into a dead end (or a terminal
		// into whatever the remaining keys happen to say)
		if toPresent && strings.TrimSpace(to) == "" {
			return spec, "", fmt.Errorf("phase %q: on_pass to is empty; name the destination phase or drop the key", spec.Name)
		}
		spec.OnPassTo = pipeline.NormalizePhaseToken(to)
		via, viaPresent, err := optionalString(onPass, "via", spec.Name)
		if err != nil {
			return spec, "", err
		}
		if viaPresent && strings.TrimSpace(via) == "" {
			return spec, "", fmt.Errorf("phase %q: on_pass via is empty; name the mechanism or drop the key", spec.Name)
		}
		spec.OnPassMechanism = passMechanism(strings.TrimSpace(via))
		toRole, toRolePresent, err := optionalString(onPass, "to_role", spec.Name)
		if err != nil {
			return spec, "", err
		}
		if toRolePresent && strings.TrimSpace(toRole) == "" {
			return spec, "", fmt.Errorf("phase %q: on_pass to_role is empty; name the terminal role or drop the key", spec.Name)
		}
		spec.OnPassToGraduationRole = strings.TrimSpace(toRole)
		// checked with the sibling key checks, so the contradiction is named
		// before any derived-vocabulary refusal can claim the same shape
		if spec.OnPassTo != "" && spec.OnPassToGraduationRole != "" {
			return spec, "", fmt.Errorf("phase %q declares both an on_pass edge to %q and a terminal to_role %q; a phase graduates to a phase or to a terminal role, never both — to move while advancing, declare via: move on the edge and the node relocates to the next phase's role", spec.Name, spec.OnPassTo, spec.OnPassToGraduationRole)
		}
		if spec.OnPassFitnessPolicy, err = parseFitnessPolicy(onPass, spec.Name); err != nil {
			return spec, "", err
		}
		// a fitness decision judges a domain the phase groups as one, as the
		// phase moves its nodes out; anywhere else it would never be asked for
		if spec.OnPassFitnessPolicy != nil && spec.OnPassToGraduationRole == "" {
			return spec, "", fmt.Errorf("phase %q: on_pass fitness_policy goes with a terminal to_role; a domain's fitness is decided as the pipeline moves it out", spec.Name)
		}
		if spec.OnPassFitnessPolicy != nil && spec.GroupingUnit != groupingUnitDomain {
			return spec, "", fmt.Errorf("phase %q: on_pass fitness_policy needs grouping unit %s, got %s; the decision judges the domain the phase moves out", spec.Name, groupingUnitDomain, spec.GroupingUnit)
		}
		if spec.OnPassFitnessPolicy != nil && spec.OnPassToGraduationRole == spec.Role {
			return spec, "", fmt.Errorf("phase %q: on_pass fitness_policy is decided when the phase moves a domain's nodes out, but to_role %q is the phase's own role, so nothing moves", spec.Name, spec.Role)
		}
	}

	onFail, onFailPresent, onFailErr := optionalDict(raw, "on_fail", fmt.Sprintf("phase %q", spec.Name))
	if onFailErr != nil {
		return spec, "", onFailErr
	}
	if onFailPresent {
		// sorted so which of several bad levels gets named is stable on replay
		granularities := make([]string, 0, len(onFail))
		for granularity := range onFail {
			granularities = append(granularities, granularity)
		}
		slices.Sort(granularities)
		for _, granularity := range granularities {
			entry := onFail[granularity]
			if !slices.Contains(onFailGranularities, groupingUnit(granularity)) {
				return spec, "", fmt.Errorf("phase %q: on_fail level %q is not an admitted level; known: %v", spec.Name, granularity, onFailGranularities)
			}
			table, ok := entry.(map[string]any)
			if !ok {
				return spec, "", fmt.Errorf("phase %q: on_fail[%q] must be a dict", spec.Name, granularity)
			}
			if err := rejectUnknownKeys(table, onFailEntryKeys, fmt.Sprintf("phase %q: on_fail[%q]", spec.Name, granularity)); err != nil {
				return spec, "", err
			}
			toRole, _, err := optionalString(table, "to_role", spec.Name)
			if err != nil {
				return spec, "", err
			}
			toRole = strings.TrimSpace(toRole)
			edge := onFailEdge{ToRole: toRole}
			// an authored on_return must name a known policy: unknown values
			// fail closed here, and whether the edge may (or must) carry one
			// at all is judged against the destination's class once
			// hold_policy has classed it
			if rawReturn, declared := table["on_return"]; declared {
				returnValue, isString := rawReturn.(string)
				edge.OnReturn = returnPolicy(strings.TrimSpace(returnValue))
				if !isString || !slices.Contains(allReturnPolicies, edge.OnReturn) {
					return spec, "", fmt.Errorf("phase %q: on_fail[%q] on_return must be one of %s, got %v", spec.Name, granularity, joinTokens(allReturnPolicies), rawReturn)
				}
			}
			// an authored entry must name its destination: reading an empty
			// to_role as "hold in place" would let a typo silently rewrite
			// the routing policy the author thought they declared
			if toRole == "" {
				return spec, "", fmt.Errorf("phase %q: on_fail[%q] declares no to_role; name the destination role or drop the entry", spec.Name, granularity)
			}
			spec.OnFailEdges[granularity] = edge
		}
	}

	return spec, suiteName, nil
}

// parseFitnessPolicy reads on_pass.fitness_policy, the kept policy a domain is
// judged under as the phase moves it out. Both fields are required: a
// decision cites the exact policy version it applied, so neither can default
func parseFitnessPolicy(onPass map[string]any, phase pipeline.PhaseType) (*fitnessPolicyRef, error) {
	raw, present, err := optionalDict(onPass, "fitness_policy", fmt.Sprintf("phase %q: on_pass", phase))
	if err != nil || !present {
		return nil, err
	}
	if err = rejectUnknownKeys(raw, fitnessPolicyKeys, fmt.Sprintf("phase %q: on_pass fitness_policy", phase)); err != nil {
		return nil, err
	}
	id, _, err := optionalString(raw, "policy_id", phase)
	if err != nil {
		return nil, err
	}
	version, _, err := optionalString(raw, "policy_version", phase)
	if err != nil {
		return nil, err
	}
	ref := fitnessPolicyRef{PolicyID: strings.TrimSpace(id), PolicyVersion: strings.TrimSpace(version)}
	if ref.PolicyID == "" || ref.PolicyVersion == "" {
		return nil, fmt.Errorf("phase %q: on_pass fitness_policy needs a policy_id and a policy_version", phase)
	}
	return &ref, nil
}

// parseSuite reads one suite: a single test dict, one validator invocation
//
//workflowcheck:ignore ranges a suite dict to populate named fields; no order is observable in the result
func parseSuite(spec, suiteName string, raw any) (suite, error) {
	dict, ok := raw.(map[string]any)
	if !ok {
		return suite{}, fmt.Errorf("pipeline spec %s suite %q must be a test dict, got %T", spec, suiteName, raw)
	}
	if err := rejectUnknownKeys(dict, suiteKeys, fmt.Sprintf("suite %q", suiteName)); err != nil {
		return suite{}, err
	}
	script, scriptOK := dict["script_name"].(string)
	wf, wfOK := dict["workflow_name"].(string)
	if _, present := dict["script_name"]; present && !scriptOK {
		return suite{}, fmt.Errorf("pipeline spec %s suite %q: script_name must be a string, got %T", spec, suiteName, dict["script_name"])
	}
	if _, present := dict["workflow_name"]; present && !wfOK {
		return suite{}, fmt.Errorf("pipeline spec %s suite %q: workflow_name must be a string, got %T", spec, suiteName, dict["workflow_name"])
	}
	// the trimmed names are also the stored ones: evidence folds under
	// this identity, and a stray space would mint a test no read matches
	script = strings.TrimSpace(script)
	wf = strings.TrimSpace(wf)
	// the error names which identity half is missing, so the author
	// fixes the right key instead of re-reading both
	switch {
	case script == "" && wf == "":
		return suite{}, fmt.Errorf("pipeline spec %s suite %q carries a test without script_name and workflow_name", spec, suiteName)
	case script == "":
		return suite{}, fmt.Errorf("pipeline spec %s suite %q carries a test without script_name", spec, suiteName)
	case wf == "":
		return suite{}, fmt.Errorf("pipeline spec %s suite %q carries a test without workflow_name", spec, suiteName)
	}
	advisory := false
	if rawAdvisory, present := dict["advisory_on_failure"]; present {
		var ok bool
		if advisory, ok = rawAdvisory.(bool); !ok {
			return suite{}, fmt.Errorf("pipeline spec %s suite %q test %s/%s: advisory_on_failure must be a bool", spec, suiteName, script, wf)
		}
	}
	// per-test tags ride only this test's own launches, never the read
	// filters: reads key on script/workflow identity and the pipeline's
	// own tags, so a per-test tag cannot narrow evidence out from under it
	tags, tagErr := stringSlice(dict, "tags", fmt.Sprintf("pipeline spec %s suite %q test %s/%s", spec, suiteName, script, wf))
	if tagErr != nil {
		return suite{}, tagErr
	}
	invocations, invErr := parseInvocations(dict, fmt.Sprintf("pipeline spec %s suite %q test %s/%s", spec, suiteName, script, wf))
	if invErr != nil {
		return suite{}, invErr
	}
	return suite{ScriptName: script, WorkflowName: wf, AdvisoryOnFailure: advisory, Tags: tags, Invocations: invocations}, nil
}

// parseInvocations reads a suite test's optional invocations: the tests its
// dispatch validator runs, each named by its 3.0.0 test entry point. Targets
// and invocation ids are minted at launch, so the spec cannot declare them
func parseInvocations(suiteTestDict map[string]any, context string) ([]specInvocation, error) {
	value, present := suiteTestDict["invocations"]
	if !present {
		return nil, nil
	}
	entries, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%s: invocations must be a list of dicts, got %T", context, value)
	}
	// an empty list is a typo, not a request to dispatch nothing
	if len(entries) == 0 {
		return nil, fmt.Errorf("%s declares an empty invocations list", context)
	}
	out := make([]specInvocation, 0, len(entries))
	// a reference may repeat: the contract allows it, and one test can run
	// under several bars in the same dispatch
	for i, entry := range entries {
		// an invocation has no name until it parses, so its position is what
		// points the author at the broken entry in a long list
		at := fmt.Sprintf("%s invocations[%d]", context, i)
		invocation, ok := entry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s is not a dict, got %T", at, entry)
		}
		if err := rejectUnknownKeys(invocation, invocationKeys, at); err != nil {
			return nil, err
		}
		point, err := parseTestEntryPoint(invocation, at)
		if err != nil {
			return nil, err
		}
		criteria, err := parseCriteria(invocation, at)
		if err != nil {
			return nil, err
		}
		out = append(out, specInvocation{TestEntryPoint: point, Criteria: criteria})
	}
	return out, nil
}

// the reference travels to the test framework verbatim, so a padded or blank
// one would address a test the framework does not know; test_type is required
// because the dispatch contract makes it so, not because the pipeline reads it
func parseTestEntryPoint(invocation map[string]any, context string) (v3.TestEntryPoint, error) {
	value, present := invocation["test_entry_point"]
	if !present {
		return v3.TestEntryPoint{}, fmt.Errorf("%s declares no test_entry_point", context)
	}
	raw, ok := value.(map[string]any)
	if !ok {
		return v3.TestEntryPoint{}, fmt.Errorf("%s: test_entry_point must be a dict, got %T", context, value)
	}
	if err := rejectUnknownKeys(raw, testEntryPointKeys, context+" test_entry_point"); err != nil {
		return v3.TestEntryPoint{}, err
	}
	var point v3.TestEntryPoint
	for _, field := range []struct {
		key string
		dst *string
	}{{"reference", &point.Reference}, {"test_type", &point.TestType}} {
		text, ok := raw[field.key].(string)
		if _, declared := raw[field.key]; declared && !ok {
			return v3.TestEntryPoint{}, fmt.Errorf("%s: test_entry_point %s must be a string, got %T", context, field.key, raw[field.key])
		}
		text = strings.TrimSpace(text)
		if text == "" {
			return v3.TestEntryPoint{}, fmt.Errorf("%s carries a test_entry_point without %s", context, field.key)
		}
		*field.dst = text
	}
	return point, nil
}

// the criterion_id is the identity of one check across every copy of it, so
// a repeat within one invocation is two bars claiming one name
func parseCriteria(invocation map[string]any, context string) ([]v3.Criterion, error) {
	value, present := invocation["criteria"]
	if !present {
		return nil, nil
	}
	entries, ok := value.([]any)
	if !ok {
		return nil, fmt.Errorf("%s: criteria must be a list of dicts, got %T", context, value)
	}
	// the contract requires at least one criterion when the list is present
	if len(entries) == 0 {
		return nil, fmt.Errorf("%s declares an empty criteria list", context)
	}
	out := make([]v3.Criterion, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	for i, entry := range entries {
		at := fmt.Sprintf("%s criteria[%d]", context, i)
		criterionDict, ok := entry.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s is not a dict, got %T", at, entry)
		}
		if err := rejectUnknownKeys(criterionDict, criterionKeys, at); err != nil {
			return nil, err
		}
		criterion, err := parseCriterion(criterionDict, at)
		if err != nil {
			return nil, err
		}
		if seen[criterion.CriterionID] {
			return nil, fmt.Errorf("%s: criteria lists criterion_id %q twice", at, criterion.CriterionID)
		}
		seen[criterion.CriterionID] = true
		out = append(out, criterion)
	}
	return out, nil
}

// the threshold rules mirror the contract's own, so a spec that loads never
// produces a dispatch the framework refuses for a bar it cannot read
func parseCriterion(criterionDict map[string]any, context string) (v3.Criterion, error) {
	var criterion v3.Criterion
	for _, field := range []struct {
		key      string
		dst      *string
		required bool
	}{
		{"criterion_id", &criterion.CriterionID, true},
		{"metric_name", &criterion.MetricName, true},
		{"operation", &criterion.Operation, true},
		{"level", &criterion.Level, false},
		{"source", &criterion.Source, false},
		{"version", &criterion.Version, false},
	} {
		text, ok := criterionDict[field.key].(string)
		if _, declared := criterionDict[field.key]; declared && !ok {
			return v3.Criterion{}, fmt.Errorf("%s: %s must be a string, got %T", context, field.key, criterionDict[field.key])
		}
		text = strings.TrimSpace(text)
		if field.required && text == "" {
			return v3.Criterion{}, fmt.Errorf("%s carries a criterion without %s", context, field.key)
		}
		*field.dst = text
	}
	if !slices.Contains(criterionOperations, criterion.Operation) {
		return v3.Criterion{}, fmt.Errorf("%s: unknown operation %q; known operations: %s", context, criterion.Operation, strings.Join(criterionOperations, ", "))
	}
	// an absent level stays absent: the contract reads it as BLOCKING
	if criterion.Level != "" && !slices.Contains(criterionLevels, criterion.Level) {
		return v3.Criterion{}, fmt.Errorf("%s: unknown level %q; known levels: %s", context, criterion.Level, strings.Join(criterionLevels, ", "))
	}
	if err := parseCriterionThresholds(criterionDict, &criterion, context); err != nil {
		return v3.Criterion{}, err
	}
	return criterion, nil
}

func parseCriterionThresholds(criterionDict map[string]any, criterion *v3.Criterion, context string) error {
	limit, hasLimit := criterionDict["limit"]
	_, hasMin := criterionDict["min"]
	_, hasMax := criterionDict["max"]
	op := criterion.Operation
	switch op {
	case v3.OperationIN, v3.OperationOU:
		if hasLimit {
			return fmt.Errorf("%s: %s takes no limit", context, op)
		}
		if !hasMin || !hasMax {
			return fmt.Errorf("%s: %s requires min and max", context, op)
		}
		for _, bound := range []struct {
			key string
			dst **float64
		}{{"min", &criterion.Min}, {"max", &criterion.Max}} {
			number, ok := numberValue(criterionDict[bound.key])
			if !ok {
				return fmt.Errorf("%s: %s must be a number, got %T", context, bound.key, criterionDict[bound.key])
			}
			if math.IsNaN(number) || math.IsInf(number, 0) {
				return fmt.Errorf("%s: %s must be a finite number", context, bound.key)
			}
			*bound.dst = &number
		}
		if *criterion.Min > *criterion.Max {
			return fmt.Errorf("%s: min must be less than or equal to max", context)
		}
		return nil
	}
	if hasMin || hasMax {
		return fmt.Errorf("%s: %s takes no min or max", context, op)
	}
	if !hasLimit {
		return fmt.Errorf("%s: %s requires limit", context, op)
	}
	if number, ok := numberValue(limit); ok {
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return fmt.Errorf("%s: limit must be a finite number", context)
		}
		criterion.Limit = number
		return nil
	}
	if op != v3.OperationEQ && op != v3.OperationNE {
		return fmt.Errorf("%s: %s requires a numeric limit, got %T", context, op, limit)
	}
	// equality may compare a string or a flag, so the limit keeps its own type
	switch limit.(type) {
	case string, bool:
		criterion.Limit = limit
		return nil
	}
	return fmt.Errorf("%s: %s limit must be a number, string or bool, got %T", context, op, limit)
}

// numberValue reads any spec number as a float64; Starlark numbers arrive as
// several Go types, and a criterion threshold may be fractional
func numberValue(value any) (float64, bool) {
	switch typed := value.(type) {
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case float64:
		return typed, true
	}
	return 0, false
}

// parseUnit reads a section's unit key; grouping and launch share one
// vocabulary, so they share one parse and its errors
func parseUnit(section map[string]any, name string, phase pipeline.PhaseType) (groupingUnit, bool, error) {
	unit, present, err := optionalString(section, "unit", phase)
	if err != nil || !present {
		return "", present, err
	}
	// an authored key must name its value: reading an empty unit as the
	// default would let a templating slip rewrite the level the author declared
	if unit == "" {
		return "", false, fmt.Errorf("phase %q: %s unit is empty; name the unit", phase, name)
	}
	if !slices.Contains(unitsFineToCoarse, groupingUnit(unit)) {
		return "", false, fmt.Errorf("phase %q: %s unit %q must be one of %s", phase, name, unit, joinTokens(unitsFineToCoarse))
	}
	return groupingUnit(unit), true, nil
}

// joinTokens lists a closed vocabulary for an error message
func joinTokens[T ~string](tokens []T) string {
	names := make([]string, 0, len(tokens))
	for _, token := range tokens {
		names = append(names, string(token))
	}
	return strings.Join(names, ", ")
}

//workflowcheck:ignore ranges a dict only to find unknown keys; the one named in the error is sorted-first, stable on replay
func rejectUnknownKeys(raw map[string]any, allowed []string, context string) error {
	var unknown []string
	for key := range raw {
		if !slices.Contains(allowed, key) {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	slices.Sort(unknown)
	return fmt.Errorf("%s: unknown key %q; known keys: %s", context, unknown[0], strings.Join(allowed, ", "))
}

func optionalString(raw map[string]any, key string, phase pipeline.PhaseType) (string, bool, error) {
	value, present := raw[key]
	if !present {
		return "", false, nil
	}
	text, ok := value.(string)
	if !ok {
		return "", false, fmt.Errorf("phase %q: %s must be a string, got %T", phase, key, value)
	}
	return text, true, nil
}

// optionalDict reads a nested dict key, refusing a present value of the
// wrong type; an absent key returns no dict and no error
func optionalDict(raw map[string]any, key string, context string) (map[string]any, bool, error) {
	value, present := raw[key]
	if !present {
		return nil, false, nil
	}
	dict, ok := value.(map[string]any)
	if !ok {
		return nil, false, fmt.Errorf("%s: %s must be a dict", context, key)
	}
	return dict, true, nil
}

// stringSlice reads a list-of-strings key with the one no-typo contract
// every spec list shares, so no call site redefines it
func stringSlice(raw map[string]any, key string, context string) ([]string, error) {
	value, present := raw[key]
	if !present {
		return nil, nil
	}
	items, ok := value.([]any)
	if !ok {
		direct, isStrings := value.([]string)
		if !isStrings {
			return nil, fmt.Errorf("%s: %s must be a list of strings", context, key)
		}
		items = make([]any, len(direct))
		for i, text := range direct {
			items[i] = text
		}
	}
	out := make([]string, 0, len(items))
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		text, ok := item.(string)
		if !ok {
			return nil, fmt.Errorf("%s: %s must contain only strings, got %T", context, key, item)
		}
		text = strings.TrimSpace(text)
		if text == "" {
			return nil, fmt.Errorf("%s: %s contains an empty entry", context, key)
		}
		if seen[text] {
			return nil, fmt.Errorf("%s: %s lists %q twice", context, key, text)
		}
		seen[text] = true
		out = append(out, text)
	}
	return out, nil
}

func intOr(raw map[string]any, key string, fallback int, phase pipeline.PhaseType) (int, error) {
	value, present := raw[key]
	if !present {
		return fallback, nil
	}
	whole, ok := integerValue(value)
	if !ok {
		return 0, fmt.Errorf("phase %q: %s must be an integer, got %v", phase, key, value)
	}
	return whole, nil
}

// integerValue reads a whole number from a spec value; Starlark integers
// arrive as several Go types
func integerValue(value any) (int, bool) {
	switch typed := value.(type) {
	case int:
		return typed, true
	case int64:
		return int(typed), true
	case float64:
		if typed != math.Trunc(typed) {
			return 0, false
		}
		// converting an out-of-range float64 is implementation-defined, so the
		// range check comes before the conversion; math.MaxInt64 rounds up to
		// 2^63 as a float64, which is why its side excludes equality
		if typed < math.MinInt64 || typed >= math.MaxInt64 {
			return 0, false
		}
		return int(typed), true
	}
	return 0, false
}

// maxWholeSeconds is the largest seconds count a time.Duration can hold:
// the duration is int64 nanoseconds, and a seconds value past this bound
// (either sign) wraps on the multiply instead of overflowing loudly
const maxWholeSeconds = math.MaxInt64 / int64(time.Second)

func fitsWholeSeconds(seconds int) bool {
	return int64(seconds) <= maxWholeSeconds && int64(seconds) >= -maxWholeSeconds
}

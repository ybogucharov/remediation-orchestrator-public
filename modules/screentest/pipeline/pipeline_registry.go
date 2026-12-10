// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/testnames"
)

// EncodeSpec encodes a spec dict the way the pipeline registry records it.
// Map keys marshal sorted, so one dict has one encoding however the script
// built it. The dict is encoded before any parsing, so a recorded spec is the
// script's own whatever the parser does
func EncodeSpec(raw map[string]any) ([]byte, error) {
	encoded, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("pipeline spec is not plain data: %w", err)
	}
	return encoded, nil
}

// RegisterPipelineArgs is one tick's pipeline as the registry records it.
// Name is also the run-selection tag every run the pipeline launches carries.
// Spec comes from EncodeSpec in workflow code, so the activity stores the
// script's bytes rather than a re-encoding of a decoded dict
type RegisterPipelineArgs struct {
	Scope    PipelineScope
	ScriptID uuid.UUID
	Name     string
	Spec     []byte
}

// PipelineNameTakenError refuses a pipeline a name another pipeline holds:
// pages select a pipeline by its name, and evidence reads select its runs by
// it, so a shared name would mix two pipelines' evidence
type PipelineNameTakenError struct {
	Name   string
	Scope  PipelineScope
	Holder PipelineScope
}

func (e *PipelineNameTakenError) Error() string {
	return fmt.Sprintf("pipeline %s/%s: pipeline name %q is already registered by %s/%s; rename one",
		e.Scope.ScriptName, e.Scope.EntrypointName, e.Name, e.Holder.ScriptName, e.Holder.EntrypointName)
}

// pgUniqueViolation is Postgres's error code (SQLSTATE) for a write that a unique index refused
const pgUniqueViolation = "23505"

// RegisterPipeline records a pipeline and the spec it ticks with in one
// transaction. Re-registering an unchanged pipeline writes nothing, and a
// distinct spec is written once per script version
func RegisterPipeline(ctx context.Context, db txBeginner, args RegisterPipelineArgs) error {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return fmt.Errorf("register pipeline: %w", err)
	}
	if err = args.Scope.Validate(); err != nil {
		return fmt.Errorf("register pipeline: %w", err)
	}
	if args.ScriptID == uuid.Nil {
		return fmt.Errorf("register pipeline %s/%s: no script id", args.Scope.ScriptName, args.Scope.EntrypointName)
	}
	if args.Name == "" {
		return fmt.Errorf("register pipeline %s/%s: no name", args.Scope.ScriptName, args.Scope.EntrypointName)
	}
	err = registerPipelineTx(ctx, db, tenantUUID, args)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != pgUniqueViolation || pgErr.ConstraintName != "uq_screentest_pipelines_name" {
		return err
	}
	// the violation aborted the transaction, which has rolled back by now, so
	// the holder is read on its own
	rows, holderErr := db.Query(ctx, `
		SELECT script_name, entrypoint_name FROM screentest_pipelines
		WHERE tenant_uuid = @tenant_uuid AND name = @name`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "name": args.Name})
	var holder PipelineScope
	if holderErr == nil {
		holder, holderErr = pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[PipelineScope])
	}
	if holderErr != nil {
		// the holder renamed away in between, or the read failed: either
		// way a retry registers or names the holder
		return fmt.Errorf("register pipeline %s/%s: name %q was taken; read its holder: %w",
			args.Scope.ScriptName, args.Scope.EntrypointName, args.Name, holderErr)
	}
	return &PipelineNameTakenError{Name: args.Name, Scope: args.Scope, Holder: holder}
}

func registerPipelineTx(ctx context.Context, db txBeginner, tenantUUID uuid.UUID, args RegisterPipelineArgs) error {
	candidate, err := DecodeSpecPhases(args.Spec)
	if err != nil {
		return fmt.Errorf("decode proposed spec for %s/%s at script version %s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, args.ScriptID, err)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("register pipeline %s/%s: begin: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err = tx.Exec(ctx, `
		INSERT INTO screentest_pipelines (tenant_uuid, script_name, entrypoint_name, name)
		VALUES (@tenant_uuid, @script_name, @entrypoint_name, @name)
		ON CONFLICT (tenant_uuid, script_name, entrypoint_name) DO UPDATE
		SET name = EXCLUDED.name,
		    updated_at = NOW()
		WHERE screentest_pipelines.name IS DISTINCT FROM EXCLUDED.name`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_name":     args.Scope.ScriptName,
			"entrypoint_name": args.Scope.EntrypointName,
			"name":            args.Name,
		}); err != nil {
		return fmt.Errorf("register pipeline %s/%s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	// the digest names the exact bytes stored beside it
	sum := sha256.Sum256(args.Spec)
	digest := hex.EncodeToString(sum[:])
	// A changed spec must preserve the phase shape registered for this script version.
	var previous []byte
	err = tx.QueryRow(ctx, `
		SELECT CASE WHEN spec_digest <> @digest THEN spec END
		FROM screentest_pipeline_specs
		WHERE tenant_uuid = @tenant_uuid AND script_name = @script_name AND entrypoint_name = @entrypoint_name
		  AND script_id = @script_id
		ORDER BY created_at DESC, spec_digest
		LIMIT 1`, pgx.NamedArgs{
		"tenant_uuid": tenantUUID, "script_name": args.Scope.ScriptName,
		"entrypoint_name": args.Scope.EntrypointName, "script_id": args.ScriptID, "digest": digest,
	}).Scan(&previous)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read registered spec for %s/%s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	if previous != nil {
		registered, decodeErr := DecodeSpecPhases(previous)
		if decodeErr != nil {
			return fmt.Errorf("decode registered spec for %s/%s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, decodeErr)
		}
		if err = compareSpecPhases(registered, candidate); err != nil {
			return fmt.Errorf("register pipeline %s/%s: phase chain and validators must match the spec registered for script version %s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, args.ScriptID, err)
		}
	}
	if _, err = tx.Exec(ctx, `
		INSERT INTO screentest_pipeline_specs (tenant_uuid, script_id, script_name, entrypoint_name, spec_digest, spec)
		VALUES (@tenant_uuid, @script_id, @script_name, @entrypoint_name, @digest, @spec::jsonb)
		ON CONFLICT DO NOTHING`,
		pgx.NamedArgs{
			"tenant_uuid":     tenantUUID,
			"script_id":       args.ScriptID,
			"script_name":     args.Scope.ScriptName,
			"entrypoint_name": args.Scope.EntrypointName,
			"digest":          digest,
			"spec":            string(args.Spec),
		}); err != nil {
		return fmt.Errorf("record pipeline %s/%s spec %s: %w", args.Scope.ScriptName, args.Scope.EntrypointName, digest, err)
	}
	if err = tx.Commit(ctx); err != nil {
		return fmt.Errorf("register pipeline %s/%s: commit: %w", args.Scope.ScriptName, args.Scope.EntrypointName, err)
	}
	return nil
}

// requireRegisteredPipeline refuses a scope no tick has registered and
// returns its spec phases, so a writer reads the spec once, before its write.
// classify marks only the refusal as the caller's mistake: a failed read is
// left unclassified so a retry can still succeed
func requireRegisteredPipeline(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope, classify func(error) error) ([]SpecPhase, error) {
	registered, err := specPhases(ctx, db, tenantUUID, scope)
	if err != nil {
		return nil, err
	}
	if registered == nil {
		return nil, classify(fmt.Errorf("unregistered pipeline scope %s/%s; no tick of it has registered its pipeline", scope.ScriptName, scope.EntrypointName))
	}
	return registered, nil
}

// PipelineRegistration is a pipeline as the registry lists it. Name is the
// label pages show and the tag its runs carry
type PipelineRegistration struct {
	Name  string
	Scope PipelineScope
}

// ListPipelineRegistrations lists the tenant's registered pipelines by name,
// so pages offer them in one order on every request
func ListPipelineRegistrations(ctx context.Context, db pgConn) ([]PipelineRegistration, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("list registered pipelines: %w", err)
	}
	rows, err := db.Query(ctx, `
		SELECT name, script_name, entrypoint_name FROM screentest_pipelines
		WHERE tenant_uuid = @tenant_uuid
		ORDER BY name`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID})
	if err != nil {
		return nil, fmt.Errorf("list registered pipelines: %w", err)
	}
	registrations, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PipelineRegistration, error) {
		var r PipelineRegistration
		return r, row.Scan(&r.Name, &r.Scope.ScriptName, &r.Scope.EntrypointName)
	})
	if err != nil {
		return nil, fmt.Errorf("list registered pipelines: %w", err)
	}
	return registrations, nil
}

var errUnknownPipeline = errors.New("unknown pipeline")

// lookupPipelineByName resolves the name once so a rename cannot redirect the spec read.
// A registration with no recorded spec returns nil phases.
func lookupPipelineByName(ctx context.Context, db pgConn, name string) (*GetPipelineResult, error) {
	pipelines, err := ListPipelineRegistrations(ctx, db)
	if err != nil {
		return nil, err
	}
	for _, p := range pipelines {
		if p.Name == name {
			phases, err := RegisteredSpecPhases(ctx, db, p.Scope)
			if err != nil {
				return nil, err
			}
			return &GetPipelineResult{Pipeline: p, Phases: phases}, nil
		}
	}
	names := make([]string, len(pipelines))
	for i, p := range pipelines {
		names[i] = p.Name
	}
	return nil, fmt.Errorf("%w %q; registered pipelines: [%s]", errUnknownPipeline, name, strings.Join(names, ", "))
}

// RegisteredSpecPhases is scope's phases as the store validates against
// them, so a page offers exactly the phases a write accepts. An unregistered
// scope reads as nil
func RegisteredSpecPhases(ctx context.Context, db pgConn, scope PipelineScope) ([]SpecPhase, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return specPhases(ctx, db, tenantUUID, scope)
}

// SpecPhase is a registered spec's phase as far as the store reads it
type SpecPhase struct {
	Name PhaseType
	// ScopeLevel is the level an override on this phase is filed at
	ScopeLevel ScopeLevel
	Successor  PhaseType `json:"-"`
	Validator  Validator `json:"-"`
}

// ReadRegisteredSpec is the spec scope ticks with, as EncodeSpec recorded it;
// nil when no tick has registered scope
func ReadRegisteredSpec(ctx context.Context, db pgConn, scope PipelineScope) ([]byte, error) {
	tenantUUID, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return readSpec(ctx, db, tenantUUID, scope)
}

// These readers share the active-version preference and recorded fallback.
const selectedPipelineSpec = `SELECT spec.spec
		FROM screentest_pipeline_specs spec
		LEFT JOIN tenant_visible_scripts active
		  ON active.tenant_uuid = spec.tenant_uuid AND active.name = spec.script_name AND active.id = spec.script_id
		WHERE spec.tenant_uuid = p.tenant_uuid
		  AND spec.script_name = p.script_name
		  AND spec.entrypoint_name = p.entrypoint_name
		ORDER BY active.id IS NOT NULL DESC, spec.created_at DESC, spec.spec_digest
		LIMIT 1`

func ReadRegisteredSpecByName(ctx context.Context, db pgConn, name string) ([]byte, error) {
	tenant, err := resolveTenantFromContext(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := db.Query(ctx, `SELECT (`+selectedPipelineSpec+`) FROM screentest_pipelines p
        WHERE p.tenant_uuid = @tenant_uuid AND p.name = @name`, pgx.NamedArgs{"tenant_uuid": tenant, "name": name})
	if err != nil {
		return nil, err
	}
	raw, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[[]byte])
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("unknown pipeline %q", name)
	}
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("pipeline %q has no recorded spec", name)
	}
	return raw, nil
}

// readSpec reads the spec the tenant's active script ticks with, so a spec
// change reaches readers with the release that ships it. A script that has not
// ticked since its activation has no row yet, so the newest recorded spec
// answers until it does. A scope no tick has registered reads as nil
func readSpec(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) ([]byte, error) {
	rows, err := db.Query(ctx, `SELECT (`+selectedPipelineSpec+`) FROM
        (SELECT @tenant_uuid::uuid AS tenant_uuid, @script_name::text AS script_name, @entrypoint_name::text AS entrypoint_name) p`,
		pgx.NamedArgs{"tenant_uuid": tenantUUID, "script_name": scope.ScriptName, "entrypoint_name": scope.EntrypointName})
	var raw []byte
	if err == nil {
		raw, err = pgx.CollectExactlyOneRow(rows, pgx.RowTo[[]byte])
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return raw, nil
}

// specPhases reads scope's phases from the spec readSpec picks. A scope no
// tick has registered has no spec and reads as nil
func specPhases(ctx context.Context, db pgConn, tenantUUID uuid.UUID, scope PipelineScope) ([]SpecPhase, error) {
	raw, err := readSpec(ctx, db, tenantUUID, scope)
	if err != nil || raw == nil {
		return nil, err
	}
	phases, err := DecodeSpecPhases(raw)
	if err != nil {
		return nil, fmt.Errorf("decode pipeline %s/%s spec: %w", scope.ScriptName, scope.EntrypointName, err)
	}
	return phases, nil
}

// ErrPipelineSpecShape marks an invalid phase declaration or a shape change within a script version.
var ErrPipelineSpecShape = errors.New("invalid pipeline phase spec")

// ValidatorPhaseName is empty for plain workflows. Dispatch workflows scope their evidence to the pipeline phase.
func ValidatorPhaseName(phase PhaseType, dispatch bool) string {
	if dispatch {
		return string(phase)
	}
	return ""
}

// DecodeSpecPhases reads the phase chain and resolves each phase's suite as a live tick does.
func DecodeSpecPhases(encoded []byte) ([]SpecPhase, error) {
	var spec struct {
		Phases []struct {
			Name     string
			Grouping struct{ Unit string }
			Suite    string
			OnPass   struct{ To string } `json:"on_pass"`
		}
		Suites map[string]struct {
			ScriptName   string `json:"script_name"`
			WorkflowName string `json:"workflow_name"`
			Invocations  []json.RawMessage
		}
	}
	if err := json.Unmarshal(encoded, &spec); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPipelineSpecShape, err)
	}
	if len(spec.Phases) == 0 {
		return nil, fmt.Errorf("%w: spec declares no phases", ErrPipelineSpecShape)
	}
	suiteNames := make(map[PhaseType]string, len(spec.Suites))
	for name := range spec.Suites {
		key := NormalizePhaseToken(name)
		if _, exists := suiteNames[key]; exists {
			return nil, fmt.Errorf("%w: spec declares suite %q twice", ErrPipelineSpecShape, key)
		}
		suiteNames[key] = name
	}
	phases := make([]SpecPhase, 0, len(spec.Phases))
	for _, phase := range spec.Phases {
		id := NormalizePhaseToken(phase.Name)
		key := NormalizePhaseToken(phase.Suite)
		if key == "" {
			return nil, fmt.Errorf("%w: phase %s names no suite", ErrPipelineSpecShape, id)
		}
		suiteName, ok := suiteNames[key]
		if !ok {
			return nil, fmt.Errorf("%w: phase %s references unknown suite %q", ErrPipelineSpecShape, id, phase.Suite)
		}
		suite := spec.Suites[suiteName]
		script, workflow := strings.TrimSpace(suite.ScriptName), strings.TrimSpace(suite.WorkflowName)
		if script == "" || workflow == "" {
			return nil, fmt.Errorf("%w: suite %q requires script_name and workflow_name", ErrPipelineSpecShape, key)
		}
		level := ScopeLevelDomain
		if ScopeLevel(phase.Grouping.Unit) == ScopeLevelRack {
			level = ScopeLevelRack
		}
		phases = append(phases, SpecPhase{
			Name:       id,
			ScopeLevel: level,
			Successor:  NormalizePhaseToken(phase.OnPass.To),
			Validator: Validator{
				ScriptName:   script,
				WorkflowName: testnames.NormalizeTestWorkflowName(workflow),
				PhaseName:    ValidatorPhaseName(id, len(suite.Invocations) != 0),
			},
		})
	}
	return phases, nil
}

func compareSpecPhases(previous, proposed []SpecPhase) error {
	previousByName := make(map[PhaseType]SpecPhase, len(previous))
	for _, phase := range previous {
		previousByName[phase.Name] = phase
	}
	for _, current := range proposed {
		phase := current.Name
		old, ok := previousByName[phase]
		if !ok {
			return fmt.Errorf("%w: added phase %s", ErrPipelineSpecShape, phase)
		}
		if old.Successor != current.Successor {
			return fmt.Errorf("%w: phase %s successor changed from %q to %q", ErrPipelineSpecShape, phase, old.Successor, current.Successor)
		}
		if old.Validator != current.Validator {
			return fmt.Errorf("%w: phase %s changed validator from %s to %s", ErrPipelineSpecShape, phase, old.Validator.label(), current.Validator.label())
		}
		delete(previousByName, phase)
	}
	if missing := slices.Sorted(maps.Keys(previousByName)); len(missing) != 0 {
		return fmt.Errorf("%w: removed phase %s", ErrPipelineSpecShape, missing[0])
	}
	return nil
}

// specPhaseLevel is phase's scope level in scope's spec; the error names the
// spec's phases so a misspelled phase is diagnosable from the message alone
func specPhaseLevel(scope PipelineScope, phases []SpecPhase, phase PhaseType) (ScopeLevel, error) {
	known := make([]string, 0, len(phases))
	for _, registered := range phases {
		if registered.Name == phase {
			return registered.ScopeLevel, nil
		}
		known = append(known, string(registered.Name))
	}
	return "", fmt.Errorf("phase %q is not in pipeline %s/%s's spec; its phases: %s",
		phase, scope.ScriptName, scope.EntrypointName, strings.Join(known, ", "))
}

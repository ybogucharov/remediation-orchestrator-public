// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/touchless"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/topology"
)

type manualPipelineLaunchArgs struct {
	Pipeline  string
	Phase     pipeline.PhaseType
	Hostnames []string
}

func (m *Module) runWithPipelineConfig(ctx workflow.Context, pipelineName, phase string, nodes []string) (string, string, error) {
	if len(nodes) == 0 {
		return "", "", errors.New("nodes_list must contain at least one hostname")
	}
	seen := make(map[string]bool, len(nodes))
	for _, h := range nodes {
		if strings.TrimSpace(h) == "" {
			return "", "", errors.New("nodes_list contains a blank hostname")
		}
		if seen[h] {
			return "", "", fmt.Errorf("nodes_list repeats hostname %q", h)
		}
		seen[h] = true
	}
	args := manualPipelineLaunchArgs{Pipeline: pipelineName, Phase: pipeline.NormalizePhaseToken(phase), Hostnames: nodes}
	// Evaluate the operator's request against the current registry once. A later
	// retry could turn a lookup failure into a launch on a changed configuration.
	call, err := m.prepareManualPipelineLaunchFn(ctx, args, temporalutil.WithActivityMaximumAttempts(1)).Get(ctx)
	if err != nil {
		return "", "", fmt.Errorf("prepare manual launch for %s/%s: %w", pipelineName, phase, err)
	}
	if call == nil || len(call.Requests) != 1 {
		return "", "", errors.New("manual launch preparation must produce one request")
	}
	r := m.LaunchScreenTests(ctx, *call)[0]
	switch r.Kind {
	case pipeline.LaunchScreenTestLaunched, pipeline.LaunchScreenTestPartial:
		return r.WorkflowID, r.RunID, nil
	case pipeline.LaunchScreenTestRefused:
		for _, host := range r.Accepted {
			delete(seen, host)
		}
		var rejected []string
		for _, host := range nodes {
			if seen[host] {
				rejected = append(rejected, host)
			}
		}
		return "", "", fmt.Errorf("launch refused for %s/%s; rejected hostnames: %s", pipelineName, phase, strings.Join(rejected, ", "))
	case pipeline.LaunchScreenTestErrored:
		return "", "", fmt.Errorf("launch failed for %s/%s: %s", pipelineName, phase, r.Error)
	default:
		detail := ""
		if r.WorkflowID != "" {
			detail = " (workflow ID " + r.WorkflowID + ")"
		}
		return "", "", fmt.Errorf("%s/%s may have started%s: %s", pipelineName, phase, detail, r.Error)
	}
}

func (sta *screentestActivities) prepareManualPipelineLaunch(ctx context.Context, args manualPipelineLaunchArgs) (*pipeline.LaunchScreenTestsCall, error) {
	m := sta.module
	// Keep the registration and its selected spec in one snapshot if a pipeline
	// is renamed or a new script version becomes active during preparation.
	var raw []byte
	err := pgx.BeginTxFunc(ctx, m.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		var err error
		_, raw, err = pipeline.LookupPipelineSpec(ctx, tx, args.Pipeline)
		return err
	})
	if err != nil {
		return nil, err
	}
	if raw == nil {
		return nil, fmt.Errorf("pipeline %q has no recorded spec", args.Pipeline)
	}
	var locations map[string]topology.NodeLocation
	if m.topologyProvider != nil {
		locations, err = m.topologyProvider.GetNodeLocations(ctx, args.Hostnames)
		if err != nil && !errors.Is(err, topology.ErrRackNamingNotConfigured) {
			return nil, err
		}
	}
	nodes := make([]touchless.NodeRef, 0, len(args.Hostnames))
	for _, hostname := range args.Hostnames {
		loc := locations[hostname]
		nodes = append(nodes, touchless.NodeRef{Hostname: hostname, Domain: loc.DomainName, Rack: loc.RackName})
	}
	tags, err := sta.getE2EDynamicThresholdTags(ctx, getE2EDynamicThresholdTagsArgs{})
	if err != nil {
		return nil, err
	}
	call, err := touchless.BuildManualLaunch(raw, args.Pipeline, args.Phase, nodes, tags.tags())
	if err != nil {
		return nil, err
	}
	req := &call.Requests[0]
	if req.Dispatch != nil {
		if m.nodeRegistryProvider == nil {
			return nil, errors.New("dispatch requires a node registry")
		}
		rows, err := m.nodeRegistryProvider.ListNodesWithFiltersCtx(ctx, noderegistry.ListNodesWithFiltersArgs{ExactHostnamesFilter: args.Hostnames, SyncStatus: noderegistry.SyncStatusCurrent, Page: 1, PageSize: math.MaxInt32})
		if err != nil {
			return nil, err
		}
		req.Dispatch.DatacenterNodeIDs, err = manualDispatchNodeIDs(args.Hostnames, rows)
		if err != nil {
			return nil, err
		}
	}
	// The preparation activity's recorded result gives replay the same ID.
	req.ManualLaunchID = uuid.NewString()
	return call, nil
}

func manualDispatchNodeIDs(hostnames []string, rows *noderegistry.ListNodesWithFiltersResult) ([]string, error) {
	byHost := make(map[string]string, len(hostnames))
	if rows != nil {
		for _, row := range rows.Nodes {
			if row == nil || row.DatacenterNodeID == "" {
				continue
			}
			if previous := byHost[row.Hostname]; previous != "" && previous != row.DatacenterNodeID {
				return nil, fmt.Errorf("multiple current node IDs for %q", row.Hostname)
			}
			byHost[row.Hostname] = row.DatacenterNodeID
		}
	}
	ids := make([]string, len(hostnames))
	for i, h := range hostnames {
		ids[i] = byHost[h]
		if ids[i] == "" {
			return nil, fmt.Errorf("no current node ID for %q", h)
		}
	}
	return ids, nil
}

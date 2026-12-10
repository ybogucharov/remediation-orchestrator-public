# Manual screen test launches from pipeline configuration

## Operator contract

`screentest.run_with_pipeline_config(pipeline, phase, nodes_list)` starts one screen test orchestration using a registered pipeline phase. The operator selects the phase and supplies a flat list of hostnames. The call returns once the launch outcome is known. The pipeline evaluates the eventual test results under its usual progression rules.

```python
launch = screentest.run_with_pipeline_config(
    pipeline="bringup",
    phase="MRST",
    nodes_list=domain_a_nodes + domain_b_nodes,
)
if launch.kind in ["launched", "partial"]:
    print(launch.workflow_id, launch.run_id, launch.accepted)
```

For an MRST phase configured with `launch.combine = 2`, this call submits both domains in one request. Passing only `domain_a_nodes` also submits one request immediately. The operator owns group selection. The same rule applies when a node still owes an earlier phase. A B run supplies evidence for B and leaves A outstanding.

## Configuration and launch

1. Resolve `pipeline` by registered name in the caller's tenant. Use the registry's existing spec selection rule, which prefers the active script version's recorded spec and otherwise returns the newest recorded spec. Resolve `phase` using normal phase-name normalization. An unknown pipeline, missing spec, or unknown phase raises a Starlark error before dispatch.
2. Require a nonempty list of distinct, nonblank hostnames. Submit the supplied nodes directly, skipping automatic discovery, prerequisite checks, quorum selection, and partner matching. The test's registered node-lock behavior still applies.
3. Use the phase's suite, validator configuration, launch parallelism, applicable run tags, and configured invocations. Apply the registered validator's `can_launch` and the phase's launch mode. Under `available`, one accepted node suffices. Under `all_or_nothing`, every requested node must pass the gate. For a dispatch suite, resolve the registry node identities and build the dispatch contract for the accepted hostnames.
4. Apply the same pipeline run-selection tag and recorded phase name as an automatic launch. Dispatch suites record the pipeline phase name. Plain suites retain their existing validator-based evidence lookup. A later tick consumes the recorded outcomes and applies its usual reset cutoffs, failure handling, and progression rules. Starting the run itself grants no phase credit.

## Approaches and return value

The selected approach returns the launch result. This lets the operator inspect a refusal or follow an accepted workflow immediately. Waiting for test completion would keep the calling script open for the entire validation and delay access to the run IDs.

Expose a Starlark value with attributes corresponding to the existing [pipeline launch result](../../../modules/screentest/pipeline/batch_launch.go). The proposed public fields are `kind`, `workflow_id`, `run_id`, `accepted`, and `error`. IDs and error text default to empty strings. The public `accepted` list expands a full acceptance to all requested hostnames.

| Kind | Meaning |
| --- | --- |
| `launched` | A run started for every requested node. Both IDs are present. |
| `partial` | A run started for the accepted subset. Both IDs are present. |
| `refused` | The accepted nodes fell below the phase's launch floor. Return the gate's accepted list and empty IDs. |
| `errored` | Launch preparation failed before sending a start. Return the error text and an empty accepted list. |
| `unknown` | The start could have reached the workflow service. Return the attempted workflow ID when available, error text, and an empty accepted list. An empty list here makes no claim about which nodes are running. |

For example, if the validator accepts two of four requested hosts, an `available` phase returns `partial` with those two hosts. The same gate answer for an `all_or_nothing` phase returns `refused` with those two hosts and starts zero runs.

## Implementation and verification

Reuse the registry spec reader and the pipeline launch path for a single request. Keep registry and validator lookups in recorded activities so workflow replay uses the original launch inputs. Share phase-to-request conversion with automatic launches where needed to keep dispatch contracts and evidence selection consistent. Preserve an uncertain start as `unknown` without automatically resubmitting it.

Acceptance tests should cover registry fallback and tenant isolation, explicit one- and two-domain MRST launches, an out-of-order B launch, and gate outcomes under both launch modes. Verify through the pipeline evidence reader that a manual result counts for the intended phase and pipeline, including when two dispatch phases share a validator. Check that an uncertain start is surfaced to the caller and that the function returns while a confirmed test is still running.

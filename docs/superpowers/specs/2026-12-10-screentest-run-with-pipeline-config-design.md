# Manual screen test launches from pipeline configuration

## Operator contract

`screentest.run_with_pipeline_config(pipeline, phase, nodes_list)` starts one screen test orchestration using a registered pipeline phase. The operator selects the phase and supplies a flat list of hostnames. The call returns once the launch outcome is known. The pipeline evaluates the eventual test results under its usual progression rules.

```python
workflow_id, run_id = screentest.run_with_pipeline_config(
    pipeline="bringup",
    phase="MRST",
    nodes_list=domain_a_nodes + domain_b_nodes,
)
print(workflow_id, run_id)
```

For an MRST phase configured with `launch.combine = 2`, this call submits both domains in one request. Passing only `domain_a_nodes` also submits one request immediately. The operator owns group selection. The same rule applies when a node still owes an earlier phase. A B run supplies evidence for B and leaves A outstanding.

## Configuration and launch

1. Resolve `pipeline` by registered name in the caller's tenant. Use the registry's existing spec selection rule, which prefers the active script version's recorded spec and otherwise returns the newest recorded spec. Resolve `phase` using normal phase-name normalization. An unknown pipeline, missing spec, or unknown phase raises a Starlark error before dispatch.
2. Require a nonempty list of distinct, nonblank hostnames. Submit the supplied nodes directly, skipping automatic discovery, prerequisite checks, quorum selection, and partner matching. The test's registered node-lock behavior still applies.
3. Use the phase's suite, validator configuration, launch parallelism, applicable run tags, and configured invocations. Apply the registered validator's `can_launch` and the phase's launch mode. Under `available`, one accepted node suffices. Under `all_or_nothing`, every requested node must pass the gate. For a dispatch suite, resolve the registry node identities and build the dispatch contract for the accepted hostnames.
4. Apply the same pipeline run-selection tag and recorded phase name as an automatic launch. Dispatch suites record the pipeline phase name. Plain suites retain their existing validator-based evidence lookup. A later tick consumes the recorded outcomes and applies its usual reset cutoffs, failure handling, and progression rules. Starting the run itself grants no phase credit.

## Approaches and return value

Return `(workflow_id, run_id)` as soon as a start is confirmed, following [`screentest.start_screen_test(..., run_async=True)`](../../../modules/screentest/screentest.go). Both IDs identify the screen test orchestration. A structured result could also report partial acceptance inline. Operators chose the existing tuple because they need to start and follow the run.

Translate the internal [pipeline launch result](../../../modules/screentest/pipeline/batch_launch.go) at the Starlark boundary.

| Internal outcome | Starlark behavior |
| --- | --- |
| `launched` or `partial` | Return the two IDs of the confirmed run. |
| `refused` | Raise an error naming the hosts the validator rejected. A refusal starts zero runs. |
| `errored` | Raise an error with the cause of the pre-start failure. |
| `unknown` | Raise an error stating that the run may have started. Include the cause and the attempted workflow ID when available so the operator can check before retrying. |

For example, if the validator accepts only `node1` and `node2` out of four hosts, an `available` phase returns the IDs of the run on those two hosts. An `all_or_nothing` phase raises a refusal naming `node3` and `node4`.

## Implementation and verification

Reuse the registry spec reader and the pipeline launch path for a single request. Keep registry and validator lookups in recorded activities so workflow replay uses the original launch inputs. Share phase-to-request conversion with automatic launches where needed to keep dispatch contracts and evidence selection consistent. Surface an uncertain start to the caller without automatically resubmitting it.

Acceptance tests should cover registry fallback and tenant isolation, explicit one- and two-domain MRST launches, and an out-of-order B launch. Verify through the pipeline evidence reader that a manual result counts for the intended phase and pipeline, including when two dispatch phases share a validator. Exercise the Starlark binding to verify tuple unpacking during full and partial runs, rejected hostname reporting on refusal, and uncertain-start errors with and without an attempted workflow ID.

# Screen Test Automation

## Screen Test Onboarding

### Orchestration

Screen tests run as a three-layer workflow stack:
```
Orchestration Workflow (1)
   -> Phase Workflows (N)
      -> Script Workflows (M per phase)
```

- **Orchestration workflow**: selects/locks nodes, generates phases, launches each phase workflow, and updates node state. Promotes passing nodes to subsequent phases until all work completes.
- **Phase workflow**: launches multiple script workflows per node group (depends on the grouping strategy defined in the phase), then consolidates those results into a single phase outcome.
- **Script workflow**: runs the actual screen-test logic for a single node group and returns a `ValidatorResult` dict.

**Important**: Screen tests are an abstraction and orchestration framework built on top of our existing workflows infrastructure. The platform provides scaffolding that:
- Manages node selection and locking
- Spawns orchestration, phase, and script workflows
- Injects different node groups and phase-specific data into your screen test implementation for use in business logic
- Tracks results of child workflows and updates node states

**The screen test platform does NOT implement test logic for you.** Your screen test implementation must handle:
- SSH connections to nodes
- Running actual test commands
- Parsing test output and determining pass/fail
- Checking thresholds and validation criteria
- Returning results in the required format

### Launch a registered pipeline phase manually

From a Starlark workflow, pass the pipeline's registered name, phase, and hostnames.

```python
workflow_id, run_id = screentest.run_with_pipeline_config(
    pipeline="bringup",
    phase="MRST",
    nodes_list=["node-a", "node-b"],
)
```

One call submits the hostnames together, even when the phase normally waits for another domain or an earlier phase. The validator checks the selected nodes. An `available` phase can launch on a subset. An `all_or_nothing` phase requires every hostname. Both return the orchestration IDs as soon as the run starts. The results count toward the named pipeline phase.

A refusal raises an error naming the rejected hosts. If the error says a run may have started, check the attempted workflow ID when available before retrying.

### Screen Test Anatomy

#### Phases
The chosen `phase_type` determines how nodes are grouped for that phase, which in turn determines how many script workflows are spawned and the node group input each one receives. Your screen test logic must use these groupings as well as the `phase_name` to drive the business logic for that phase.

Phase types come from a predefined list:

| Phase Type | Description | Settings |
| --- | --- | --- |
| `fpt_random` | Randomly groups nodes into fixed-size groups. Useful for distributing nodes evenly across test groups. | `group_size` (int): Number of nodes per group<br>`allow_uneven` (bool): Whether to allow groups with fewer nodes |
| `regex` | Groups nodes based on regex pattern matching with capture groups. Useful for grouping by rack, row, or other hostname patterns. | `pattern` (string): Regex pattern to match hostnames<br>`group_index` (int): Which capture group to use for grouping (default: 1) |
| `individual` | Creates one group per node. Useful for running tests against each node individually. | None |
| `single` | Creates a single group containing all nodes. Useful for tests that require all nodes together. | None |
| `slurm_topology` | Groups nodes based on Slurm topology information. Useful for topology-aware testing. | None |

#### Inputs

Screen test functions are executed in script workflows and receive the following inputs:

**Required Parameters:**

- `node_group` (screentest.NodeGroup): The group of nodes to validate
  - `node_group.id` (string): Unique identifier for this node group
  - `node_group.nodes` (list[string]): List of node hostnames in this group

**Optional Parameters:**

- `phase_name` (string): The name of the current phase being executed. Use this to implement phase-specific logic (see example below)
- `launch_args` (dict[string:any]): User-defined arguments configured via `launch_args_config` when registering the validator. Common examples include:
  - `dry_run` (bool): Whether to run in dry-run mode
  - `owner` (string): Owner or team identifier
  - `timeout` (int): Custom timeout values
- `cluster_id` (string): Legacy compatibility input. New workflows should use tenant-scoped module APIs instead of relying on this value.

**Example:**

```python
def my_screen_test(node_group, phase_name, launch_args):
    dry_run = launch_args.get("dry_run", False)
    
    if phase_name == "burn_in":
        # Run burn-in test logic
        pass
    elif phase_name == "validation":
        # Run validation test logic
        pass
    
    return {
        "result": True,
        "failure_reason": "",
        # ... other fields
    }
```

#### Outputs

Screen test functions **must** return a `ValidatorResult` object following this schema (from `screentest_orchestrator.go`):

```go
type ValidatorResult struct {
	Result         bool              `json:"result"`
	FailureReason  string            `json:"failure_reason"`
	FailedTest     string            `json:"failed_test"`
	ReproCmd       string            `json:"repro_cmd"`
	LogPath        string            `json:"log_path"`
	KnownBadNodes  map[string]string `json:"known_bad_nodes"`
	SkippedNodes   map[string]string `json:"skipped_nodes"`
	NonFatalErrors []string          `json:"non_fatal_errors"`
}
```

In Starlark/Python, return a dictionary with the following fields:

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `result` | bool | Yes | Overall test result: `True` if passed, `False` if failed |
| `failure_reason` | string | No | Human-readable explanation of why the test failed |
| `failed_test` | string | No | Name or identifier of the specific test that failed |
| `repro_cmd` | string | No | Command that can be used to reproduce the failure |
| `log_path` | string | No | Path to detailed log files for this test run |
| `known_bad_nodes` | dict[string:string] | No | Map of node hostnames to failure reasons for nodes that are known to be bad |
| `skipped_nodes` | dict[string:string] | No | Map of node hostnames to reasons for nodes that were skipped |
| `non_fatal_errors` | list[string] | No | List of errors that occurred but didn't cause the test to fail |

**Example:**

```python
def _result(result=True, failure_reason="", failed_test="", known_bad_nodes=None):
    return {
        "result": result,
        "failure_reason": failure_reason,
        "failed_test": failed_test,
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": known_bad_nodes or {},
        "skipped_nodes": {},
        "non_fatal_errors": [],
    }

# Usage in a screen test
if test_failed:
    return _result(
        result=False,
        failure_reason="GPU memory test failed",
        failed_test="gpu_memory_bandwidth",
        known_bad_nodes={"node-001": "Insufficient bandwidth", "node-002": "ECC errors"}
    )
```

**Node Status Determination:**

The orchestrator uses the ValidatorResult to determine node status:
- Nodes in `known_bad_nodes`: marked as **failed**
- Nodes in `skipped_nodes`: marked as **skipped**
- If `result=True` and node not in above maps: marked as **passed**
- If `result=False` and node not in above maps: marked as **failed**
- If error occurs during execution: marked as **unknown**

### Screen Test Registration

Screen tests are registered using `screentest.validator()`, which is where you declare phases and launch arguments. This function accepts the following parameters:

**Required:**
- `validation_workflow`: This is the main screen test logic that is executed in script workflows (must accept `node_group` and return a `ValidatorResult` dict)

**Optional:**
- `on_node_pass`: Workflow to handle passed nodes (receives a `node_group` when nodes pass)
- `on_node_fail`: Workflow to handle failed nodes for compensating actions (receives a `node_group` when nodes fail)
- `preset_config_json`: JSON string defining phase configurations (use `preset_config()` to generate this - see skeleton example below)
- `launch_args_config`: List of launch argument definitions that will be exposed in the UI. Each definition is a dict with:
  - `name` (string, required): The argument name
  - `type` (string, required): One of `"string"`, `"number"`, or `"boolean"`
  - `default` (any, required): Default value for the argument
  - `description` (string, optional): Description shown in the UI
- `can_launch`: Function to check if the screen test can be launched on specific nodes. Receives a list of hostnames and must return a filtered list of hostnames that can be tested.

**Example:**

```python
skeleton_screen_test_wf = register_workflow(skeleton_screen_test)
screentest.validator(
    skeleton_screen_test_wf,
    preset_config_json = preset_config(),
    launch_args_config = [
        {"name": "dry_run", "type": "boolean", "description": "Dry run", "default": True},
        {"name": "owner", "type": "string", "description": "Owner label", "default": "new-hire"},
    ],
)
```

### Authoring a New Screentest

1. Create a new `*.star` script in your deployment's workflow-script directory.
2. Implement a workflow entrypoint that accepts `node_group` (and optionally `phase_name`, `launch_args`) and returns a `ValidatorResult` dict.
3. Register the workflow with `register_workflow(...)`.
4. Register the screentest with `screentest.validator(...)` (see the "Registration" section under "Screen Test Anatomy" for parameter details).
5. If you need phase-specific logic, implement a `phase_name` switch like the example above.
6. If you need custom phase grouping or launch args, provide `preset_config()` and `launch_args_config` to `screentest.validator(...)`. You can copy the skeleton example below for a minimal working example that illustrates the structure of a screen test.

```python
"""Minimal screentest skeleton."""

PHASE_PER_NODE = "per_node"
PHASE_ALL_NODES = "all_nodes"

LAUNCH_ARG_DRY_RUN = "dry_run"
LAUNCH_ARG_OWNER = "owner"

def _result(result = True, failure_reason = "", failed_test = "", known_bad_nodes = None):
    return {
        "result": result,
        "failure_reason": failure_reason,
        "failed_test": failed_test,
        "repro_cmd": "",
        "log_path": "/tmp/test.log",
        "known_bad_nodes": known_bad_nodes or {},
        "skipped_nodes": {},
        "non_fatal_errors": [],
    }

def skeleton_screen_test(node_group, phase_name, launch_args):
    """Screentest skeleton entrypoint.

    Args:
      node_group: screentest.NodeGroup, group to validate.
      phase_name: string, phase name for this group.
      launch_args: dict[string:any], launch args for this run.

    Returns:
      dict: ValidatorResult.
    """
    dry_run = launch_args.get(LAUNCH_ARG_DRY_RUN, False)
    owner = launch_args.get(LAUNCH_ARG_OWNER, "unknown")

    if phase_name == PHASE_PER_NODE:
        print("per-node phase for %s dry_run=%s owner=%s" % (node_group.nodes, dry_run, owner))
        return _result(result = True)
    if phase_name == PHASE_ALL_NODES:
        print("single-group phase for %s dry_run=%s owner=%s" % (node_group.nodes, dry_run, owner))
        return _result(result = True)
    return _result(
        result = False,
        failure_reason = "Unknown phase name: " + phase_name,
        failed_test = "unknown_phase",
        known_bad_nodes = {node: "Unknown phase" for node in node_group.nodes},
    )

def preset_config():
    return json.encode(
        {"phases": [
            {"name": PHASE_PER_NODE, "phase_type": "individual", "phase_settings": {}},
            {"name": PHASE_ALL_NODES, "phase_type": "single", "phase_settings": {}},
        ]},
    )

def _launch_arg_config(name, arg_type, description, default):
    return {"name": name, "type": arg_type, "description": description, "default": default}

skeleton_screen_test_wf = register_workflow(skeleton_screen_test)
screentest.validator(
    skeleton_screen_test_wf,
    preset_config_json = preset_config(),
    launch_args_config = [
        _launch_arg_config(LAUNCH_ARG_DRY_RUN, "boolean", "Dry run", True),
        _launch_arg_config(LAUNCH_ARG_OWNER, "string", "Owner label", "new-hire"),
    ],
)
```
7. Follow [Screen Test local development](LOCAL_DEVELOPMENT.md) to start the public service with Screen Test and its dependencies enabled, and populate disposable local inventory if needed. The inventory flags do not create Screen Test reports. The skeleton above exercises orchestration; rich SNST/MNST report cells require a validator that stores compatible test results.

8. Register your script with your local Remediation Orchestrator instance so it shows up in the UI:

   `curl --fail-with-body -X POST http://localhost:6787/api/v1/script/local_screen_test.star --data-binary @/path/to/local_screen_test.star`
   
   **Alternative**: You can also use the interactive Swagger docs at http://localhost:6787/swagger/index.html#/scripts/post_api_v1_script__name_ to build your POST request
   
9. Open Remediation Orchestrator in the browser and navigate to "Screen Tests" module > "New Workflow"
10. Select the skeleton workflow from the "Validation Workflow" drop down menu
11. To locate valid test nodes open http://localhost:6787/slurm/nodes?dir=asc&filter_state=IDLE&page=1&page_size=25&sort=node_id and select two nodes in the `IDLE` state. Then in the "Node Selection" menu select "Explicit Nodes" and paste the node IDs (e.g. "node-001"). After adding these nodes click "Show Preview" to validate that Remediation Orchestrator was able to locate them.
12. You can now re-order the sequence in which phases will execute and also explicitly set the launch arg values in the UI.
13. Click "Start Screen Test", you should be able to view the fine-grained Temporal activity sequence across the workflows comprising the screen test in the Temporal UI.

## Launching Multi-Rack and Workload Tests

Register your deployment's validation workflows before launching them. The following examples use synthetic rack, node, and reservation names; replace them with values from your own inventory.

### Multi-Rack Screen Test

1. Open `/screen-test/new` on your Remediation Orchestrator instance and choose your registered multi-rack validation workflow.
2. Under **Node Selection**, choose **Slurm Query**. Select your reservation (for example, `screen-test-reservation`) and a hostname pattern that extracts a rack identifier (for example, `^rack(\d+)-`, capture group `1`). Select the target racks, such as `001,002,003`.
3. Click **Show Preview** and verify the selected nodes.
4. Configure a phase using **Regex Pattern Grouping** with the same rack pattern and capture group. This creates one node group per rack.
5. If your validator supports retrying smaller groups, enable **Sieve Mode**. For example, set **Minimum Group Size** to `4` and **Maximum Node Attempts** to `5`.
6. Click **Launch Workflow**.

### Workload Screen Test

1. Open `/screen-test/new` and choose your registered workload validation workflow.
2. Choose **Explicit Nodes** and enter the nodes that passed the prerequisite tests, one per line. To expand a Slurm node list, use `scontrol show hostnames 'rack001-node[01-02,04-06]'`.
3. Click **Show Preview** and verify the nodes. Set any reservation launch arguments declared by your workflow. Use the same input and passing-node reservation if passing nodes should remain in the reservation under test.
4. Confirm the phase configuration; a **Single Group** phase is appropriate when all selected nodes must participate together.
5. Leave **Sieve Mode** disabled when the workload requires the complete group.

## Node Health History Synchronization

The `screentest` module can periodically copy node health history from another Remediation Orchestrator instance. Synchronization is disabled by default. Configure these fields in `[modules.screentest]` or the tenant's module configuration:

| Field | Purpose and default |
| --- | --- |
| `sync_node_health_history_enabled` | Enables the periodic sync; defaults to `false`. |
| `sync_node_health_history_interval` | Time between syncs; defaults to `30m`. |
| `sync_node_health_history_base_url` | Source Remediation Orchestrator base URL, such as `https://maestro.example.com`; required when sync is enabled. |
| `sync_node_health_history_source_tenant_uuid` | Selects the source Remediation Orchestrator tenant through the `X-Tenant-UUID` request header. Empty selects Remediation Orchestrator's default tenant; a configured value must be a UUID. |
| `sync_node_health_history_token_auth_enabled` | Enables Microsoft Entra token authentication; defaults to `false`. |
| `sync_node_health_history_entra_tenant_id` | Authentication provider tenant used to request the access token. Defaults to empty, with no fallback; required before making authenticated sync requests. |
| `sync_node_health_history_entra_client_id` | Application client ID; required for enabled authenticated sync. |
| `sync_node_health_history_entra_client_secret` | Application client secret; required for enabled authenticated sync. Supply it through your private configuration or secret mechanism. |
| `sync_node_health_history_app_scope` | Requested token scope; required for enabled authenticated sync. |

The authentication provider tenant, source Remediation Orchestrator tenant UUID, and application scope serve different purposes. Configuring one does not supply either of the others. Configure the authentication tenant and its related authentication settings through the full module configuration; the onboarding form does not expose these settings.

Previously valid configurations without the provider tenant still load, including configurations recorded in workflow history. Replay keeps the recorded workflow commands. The tenant is checked when an authenticated HTTP request is attempted: an empty or whitespace-only value returns an error before using a cached token, creating credentials, adding the authentication header, or sending the request. Existing activity retry behavior applies to this request error. Disabled and unauthenticated sync do not require the provider tenant.

Before activating a new binary, configure an explicit authentication tenant for every authenticated sync consumer, including configurations stored in the database. Ordinary dynamic activity calls resolve the active configuration; explicitly pinned configuration references require a separate readiness check and may still omit the tenant after active configuration is updated. Resolve affected pinned consumers through an operator-owned transition when they must continue authenticating. Updating active configuration does not rewrite recorded workflow history.

Confirm that staged configuration and provider identity remain compatible with the old binary, or use a controlled binary/configuration transition with a known rollback. After activation, verify a successful authenticated sync and check for missing-tenant request errors.

## Database Schema

Screen test tables and migrations are defined in [`../../schema/`](../../schema/). Consult those definitions together with the stores in [`history/`](history/), [`pipeline/`](pipeline/), and [`results/`](results/) for current relationships and tenant scoping.

# Manual pipeline phase launch implementation plan

**Goal.** Give operators a Starlark call that launches a registered phase against their chosen hostnames and returns the orchestration IDs immediately.

**Architecture.** Resolve the registered spec in a tenant-scoped activity. Reuse the touchless phase and suite interpretation to prepare one request for the existing screen test batch launcher. Translate that request's result at the Starlark boundary.

**Stack.** Go, PostgreSQL, Temporal, Starlark, and Bazel. See the [approved API contract](../specs/2026-12-10-screentest-run-with-pipeline-config-design.md). Execute the tasks in order with the executing-plans or subagent-driven-development skill.

## Global constraints

- One call submits one orchestration. Operators own phase and node selection, including incomplete groups and out-of-order phases.
- Use the registry's active-version preference and newest-recorded fallback. Use the pipeline's evidence identity, validator lock settings, and launch mode.
- Keep external reads and starts inside activities. Return the confirmed workflow and run IDs without waiting for completion.

## Review focus

| Case | Expected behavior | Task |
| --- | --- | --- |
| Two tenants use the same pipeline name | Resolve only in the caller's tenant | 1 |
| Two phases share a dispatch validator | Each run counts only for its own phase | 2, 4 |
| Node registry answers in a different order | Each hostname stays paired with its own durable ID | 2 |
| Two manual calls start in the same second | Distinct executions and dispatch invocation IDs | 3 |
| A start acknowledgement is lost | Surface uncertainty without resubmitting | 3 |

### Task 1. Resolve the spec by registered name

- [ ] Extend `modules/screentest/pipeline/pipeline_registry_test.go` with `TestPipelineRegistry/manual_launch_resolves_the_registered_name`. Cover the same name in two tenants, unknown name, missing spec, active-version preference, and newest-recorded fallback. Check the selected spec content, including when a newer row exists for an inactive version.
- [ ] Run `bazel test //modules/screentest/pipeline:pipeline_test --test_filter=TestPipelineRegistry/manual_launch_resolves_the_registered_name` and confirm the new lookup is missing.
- [ ] Factor the registry lookup out of the reset branch’s `GetPipeline` into `LookupPipelineSpec`. Resolve the name using the tenant’s registrations and use `ReadRegisteredSpec` for version selection. Keep the registration and selected spec in one read-only snapshot for manual launch. Preserve the reset API’s behavior for registrations without a spec.
- [ ] Rerun the registry tests and commit the lookup with its tests.

### Task 2. Build a pipeline launch from explicit nodes

- [ ] Add a table test in `modules/screentest/touchless/launcher_test.go` for a stored spec with two phases sharing one validator, and a separate plain-suite fixture. Compare manual and automatic request fields for the same inputs. Verify one request for either one or two domains when `combine = 2`, floor 1 for `available`, full input length for `all_or_nothing`, and a blank recorded phase name for a plain suite.
- [ ] Run `bazel test //modules/screentest/touchless:touchless_test` to see the missing request builder. In `touchless/launcher.go`, add `BuildManualLaunch(spec []byte, phase pipeline.PhaseType, nodes []NodeRef, dynamicTags []string) (pipeline.LaunchScreenTestsCall, error)`. Share the relevant suite, phase, parallelism, and request-building helpers from `spec.go`, `bindings.go`, and `LaunchAll`. Decode the stored JSON and reuse the configured defaults. Keep platform wiring and tick discovery outside this operation.
- [ ] Apply the registered pipeline name, phase and suite tags, applicable topology labels, dynamic threshold tags, and configured stagger. Leave `StartedEarlier` false for an immediate first start. Reuse the dispatch criteria, recording name and validator-contract checks. Plain suites also use their registered defaults and lock mode.
- [ ] In a new `modules/screentest/manual_pipeline_launch.go`, add the read-only preparation activity and register it alongside the other screen test activities in `screentest.go`. It consumes the three public arguments and returns the prepared single-request call. Validate the input before lookup. Resolve current node identities using existing tenant-aware providers, preserving caller order. Report a missing or ambiguous dispatch identity before sending a start. Use the existing recorded dynamic-tag read or its activity implementation.
- [ ] Add `TestPrepareManualPipelineLaunch` in `manual_pipeline_launch_test.go` for unordered registry results, missing identities, empty/blank/duplicate inputs, and unknown phases. Check the hostname/ID pairs in the prepared request. Run Gazelle and the touchless and screentest test targets, then commit.

### Task 3. Expose the Starlark function and translate the launch outcome

- [ ] Add binding tests in `manual_pipeline_launch_test.go` using the existing screen test binding harness. Unpack `workflow_id, run_id = screentest.run_with_pipeline_config("bringup", "MRST", nodes)`. Check identical tuple shape for a full and a partial launch, the requested-minus-accepted hostnames on refusal, the underlying pre-start error, and uncertainty with and without an attempted workflow ID.
- [ ] Run `bazel test //modules/screentest:screentest_test --test_filter=TestRunWithPipelineConfig`. Confirm the binding is missing. Add it alongside `start_screen_test` in `screentest.go`, backed by `runWithPipelineConfig(ctx workflow.Context, pipelineName, phase string, nodes []string) (string, string, error)` in `manual_pipeline_launch.go`.
- [ ] Call the preparation activity, then `Module.LaunchScreenTests` once. Translate the single result per the spec. Preserve the launch activity's one-attempt policy. Test that the Starlark workflow can finish while the launched test remains running.
- [ ] In `pipeline/batch_launch.go` and `batch_launch.go`, support an optional per-call identity for manual requests. Generate it once per logical call with a recorded Temporal side effect. Use it to separate same-second workflow starts and to namespace manual dispatch invocation IDs, including two calls in the same parent workflow. Keep the zero-value path compatible with existing automatic request payloads. Cover both replay stability and repeated-call uniqueness in `batch_launch_test.go`.
- [ ] Run the binding and batch launcher tests, then commit the Starlark entry point and identity handling.

### Task 4. Verify that manual results count

- [ ] Extend `modules/screentest/screentest_pipeline_reads_test.go` with an integration case using the existing history store fixtures as needed. Persist results from the actual prepared launch options and query through the same evidence reader as a tick. Assert a manual B pass is visible for B even when A is outstanding, another dispatch phase using the same validator receives no credit, and a different pipeline tag receives no credit. Cover the plain-suite evidence lookup as well.
- [ ] Exercise the regression against a mismatched tag or phase to confirm it detects misattributed evidence. Restore the correct mapping and run `bazel test //modules/screentest/...`. Record any external-service failures separately.
- [ ] Document the call in `modules/screentest/README.md` with tuple unpacking and refusal behavior. Update generated Starlark references via the repository documentation workflow. Run `bazel run //tools/gazelle`, `bazel run //tools/format`, `bazel run //docs:sync`, and `bazel build //docs:build`. Inspect generated changes, rerun affected tests, and commit the evidence tests and documentation.

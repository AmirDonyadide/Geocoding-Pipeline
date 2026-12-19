# Documentation

**New to the project?** Start with the [one-page brief](PROJECT_BRIEF.md).
Then follow [one synthetic record](INSPECTING_RESULTS.md#one-synthetic-record)
to see why the top-ranked result can still be unsuitable for research.

## Choose a task

| I want to… | Start here | For detail |
|---|---|---|
| Check what is complete | [Handover](../HANDOVER.md) | [Stage status and revisions](DEVELOPMENT_PROGRESS.md) |
| Run a local example | [Mac quickstart](../README.md#offline-quickstart) | [Runtime requirements](EXECUTION.md#offline-runtime-profile-v1) |
| Interpret results | [Results guide](INSPECTING_RESULTS.md) | [Output dictionary](runbooks/PER_FILE_DELIVERY.md#reading-the-package) |
| Understand the method | [Project overview](PROJECT_OVERVIEW.md) | [Pipeline specification](PIPELINE.md) and [data model](DATA_FLOW.md) |
| Find a contract | [Stage guide](stages/README.md) | [All stage records](stages/REFERENCE_INDEX.md) and [owner decisions](DECISIONS.md) |
| Check reported numbers | [Reports](../reports/README.md) | [Machine summaries](../reports/generated/README.md) and [independent reviews](../review/README.md) |
| Design a comparison | [Benchmark](BENCHMARK_SAMPLE.md) | [Review subset](DEVELOPMENT_REPORTING.md) and [evaluation protocol](runbooks/DEVELOPMENT_FEASIBILITY.md) |
| Reproduce an earlier result | [Reproducibility](REPRODUCIBILITY.md) | [Historical records](history/README.md) |
| Develop or operate the pipeline | [Development workflow](DEVELOPMENT_WORKFLOW.md) | [Runbooks](runbooks/README.md) and [Goethe assets](../cluster/goethe_nhr/README.md) |

## Where material belongs

- **`docs/`** holds project-wide guides. **`stages/`** holds scientific
  contracts, reviews and implementation records. Keep machine-readable
  inputs in [scientific_assets/](scientific_assets/).
- **[runbooks/](runbooks/README.md)** groups procedures by task. Its index
  also links the four `V0_1_` guides retained at their original paths for
  existing contracts and receipts.
- **[reports/](../reports/README.md)** holds sanitized results.
  **[review/](../review/README.md)** holds independent checks.
  **[docs/history/](history/README.md)** preserves superseded plans and dated
  checkpoints. Read each record within its original scope.

For a new result, link the dated evidence and update the
[progress record](DEVELOPMENT_PROGRESS.md). Preserve previous reports and
frozen contracts. A successful test does not grant permission to access
protected inputs or contact a service. Check [privacy](PRIVACY_AND_SECURITY.md),
[execution rules](EXECUTION_POLICY.md) and [repository instructions](../AGENTS.md).

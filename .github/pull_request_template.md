## Change

Describe the change, why it helps and any rollout or rollback considerations.

## Verification

List checks run, results and any remaining gaps.

## Dependencies

Follow the [dependency policy](../docs/project/DEPENDENCIES.md). Delete this section for unchanged dependencies and approved reuse within scope.

For routine upgrades, summarize release notes, review the affected inventory diff under `tools/dependencies` and include scan and test results. For isolated test helpers, give the coordinate, upstream, license, purpose and isolation.

For new direct dependencies, expanded use or elevated risk, complete the following.

- **Identity and need** — Exact component, version, upstream link, owner, intended scope and reason for the choice.
- **Trust** — Evidence for artifact origin and integrity, maintenance, license and advisory review.
- **Impact** — Transitive changes, permissions, data flows, SDK compatibility, performance and rollback.
- **Decision** — Link tests and any required benchmark, register update or expiring exception. Identify the responsible reviewer.

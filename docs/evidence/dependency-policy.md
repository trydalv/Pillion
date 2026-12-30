# Initial dependency review

29 December 2026 · Working tree on `feature/m3-delivery-engin` based on `dbcc9b1`

The [dependency policy](../project/DEPENDENCIES.md) accepts the current Go and Kotlin runtime components for their documented purposes. Existing experience with franz-go supports keeping it as the production client. New modules from the same publisher still need review. The Grafana integration currently consists of a dashboard.

## Evidence

- Ran `git status --short --branch`, `git log -1 --oneline`, `git ls-files -co --exclude-standard` and `git grep --untracked`. Included uncommitted work and inspected imports, manifests, build definitions and the existing workflow with PowerShell.
- Compared direct external requirements in the engine, contract, simulator and benchmark loop Go manifests against exact names in the policy. All 12 distinct names were covered across runtime and restricted uses. The local contract is first-party. The OTLP protocol package is imported directly by a test.
- Compared the SDK's explicit Gradle `api` and `implementation` declarations with the register. All seven coordinates were covered. Kotlin standard library use is listed separately. The sample's snapshot, test dependencies, generated-code tools and compile-only annotations are outside the runtime approval list.
- Checked local documentation links and anchors and ran `git diff --check`. This review changed Markdown only. No dependencies were installed or upgraded.

## Remaining work

This initial inventory predates [automated checks and Go updates](dependency-checks.md). It does not verify binary provenance, license compliance, vulnerability status or the complete resolved graph.

Next, follow the [release checks](../project/MILESTONES.md#dependency-governance) and record the resolved versions and findings for the candidate revision. Keep the [subscription lifecycle experiment](../project/VERIFICATION.md#subscription-lifecycle) as the next engineering task.

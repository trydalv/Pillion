# Fifth release review

Candidate `0.1.0-alpha.5` compared with `0.1.0-alpha.4`. See the [round 2 evidence](ASTRA-round-2.md) and [release procedure](../operations/RELEASING.md).

## Scope

The sidecar preserves terminal handler failures during unrelated commit or quarantine errors. The replay preview validates generated IDs and retry history is bounded without silently discarding existing entries. The pilot reports separate evidence for identity agreement and physical coverage. The workflow checks the signed SDK archive before upload.

The wire contract, SDK sources and dependency versions are unchanged. The orders example selects the candidate version of both artifacts. The public installation instructions and version badge stay on the last published release until publication is confirmed.

## Local evidence

- Go tests and vet passed for the engine, contract, dependency tools and benchmark fixture. The simulator covered stop and wait, uncertain writes, reassignment before acknowledgement, catalog correction and a client credential change. Local simulation omitted the race detector on Windows.
- The 21 pilot tests passed against the published alpha 4 SDK. The alpha 4 Maven package passed the expanded local checks. These checks do not certify the new signed archive.
- Both Kubernetes overlays rendered locally. Before deploying, replace the two digest placeholders and follow the [pilot guide](../../bench/pilot/README.md).

## Release gates

1. Review the new retry-history resource limit and [metric changes](../../deployment/observability/README.md). Confirm the protected branch checks, including the race-enabled simulations, Docker tests, dependency checks and signed-bundle fixtures.
2. Confirm the release environment contains the approved public signing key in `SIGNING_PUBLIC_KEY`. Keep the private signing material in the existing secrets.
3. Only tag a reviewed green main commit. Require the tag workflow to verify the exact ZIP before approving publication in Maven Central. Record the actual image digest and validate the orders example with the published pair before updating the public version badge.

The local checks do not establish production readiness, cloud compatibility, unchanged throughput or eight-hour memory stability. The [combined staging scenarios](../project/VERIFICATION.md#round-2-combined-failures) remain open.

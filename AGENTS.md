# Pillion agent handoff

This project standardizes Kafka access for application teams with limited Kafka experience. The platform team owns the sidecar.

## Resume work

1. Check `git status --short --branch` and `git log -1 --oneline`. Preserve unrelated changes. Work on a branch and open a pull request, because `main` is protected.
2. Read the [roadmap](docs/project/ROADMAP.md) for what comes next, and the [fresh look of 1 January 2027](docs/evidence/fresh-look.md) for the known faults behind it. The [milestones](docs/project/MILESTONES.md) keep the decisions and the evidence of earlier work.
3. Read the [architecture](docs/design/ARCHITECTURE.md) for the rules that must never break, the [protocol](docs/design/PROTOCOL.md) before you touch the contract, and the [engine guide](engine/README.md) or [SDK guide](sdk/README.md) before you touch that part. [Operations](docs/operations/OPERATIONS.md) and [verification](docs/project/VERIFICATION.md) say how it is run and tested.
4. The maintainer runs the [tests at work](docs/operations/WORK-TESTS.md) against Confluent Cloud. Do not claim anything about the cloud from local measurements, and never apply a template with placeholders to a live cluster. Keep live replay separate from the sidecar.
5. When you finish, update the roadmap and add evidence with commands, results and open risks. Update the contract page if a measured decision changes it. Do not check off anything without evidence.

## Dependency decisions

Follow the [dependency policy](docs/project/DEPENDENCIES.md) before adding imports, changing dependencies or introducing build tools. Reuse approved components within their listed scope without a separate request. Check the exact coordinate and purpose, including when a package already appears transitively. A publisher name alone grants no approval.

For a new dependency or expanded scope, include the policy's review record with the change. Keep unverified packages out of the build. Flag gaps for a maintainer and never approve your own addition or exception. Keep test helpers out of release artifacts.

Run the [automated checks](docs/project/DEPENDENCIES.md#automated-checks) for dependency changes. Inspect inventory diffs and recheck the packaged SDK after a fresh export. Never regenerate a baseline just to silence a check.

## Project boundaries

- The product is **Pillion**, a sidecar for Apache Kafka. Do not put Kafka in the product name. Keep the technical `sidecar` names in message headers, the gRPC contract and metrics. The repository is called Pillion, but the Go module paths still have its old name.
- Follow the [direction](docs/design/ARCHITECTURE.md#direction): Kafka only, one sidecar per pod and thin SDKs. Check proposed features against its rules for additions. Support for other brokers is out of scope.
- Go server, bidirectional gRPC, Avro events, Kotlin-first SDK with no required framework. No HTTP messaging API or application-controlled commits. Keep the wire contract usable from other languages.
- Topic and ACL provisioning already exists. Do not add a controller, grant permissions or auto-create production resources. Use synthetic data and local test credentials. Never commit credentials, customer records or payload dumps.
- Keep experiments in `bench/`. The M2 probe is isolated under `contract/`.
- The first Kotlin prototype was removed and remains in Git history at `5901687`. Do not copy its performance numbers, consumer model or security assumptions. Its [known faults](docs/design/ARCHITECTURE.md#regressions-from-the-historical-prototype) stay as regression cases.
- Keep the README honest and current. Its lists of what Pillion [can do](README.md#what-it-can-do), [cannot do yet](README.md#what-it-cannot-do-yet) and [will never do](README.md#what-it-will-never-do) follow the latest evidence, whether that is better or worse. When a change adds or removes a limit, or a measurement moves a number, update the README in the same pull request. Link the test and correct the dates. The same number can also appear in its [speed tables](README.md#how-fast-is-it) and order table, and in the [SDK guide](sdk/README.md#choose-an-order).
- Keep the README short enough to read in a few minutes. Put details in the linked pages.
- List only tested things under what it can do. Mark plans as plans, without dates. Never state a number that no linked test measured.
- Keep Markdown under `docs/`, except for README files beside the code they describe. Use `design/`, `operations/`, `project/` and `evidence/`, with raw results in `evidence/data/`. List new pages in the [index](docs/README.md).
- A Spring adapter and shared Helm/application template integration are follow-ups. Neither is a prerequisite for the core SDK or local benchmark.

## Decision status

The organization supplied the environment and workload characteristics. Specific RPC names, config keys, defaults, thresholds and package layout are proposals until tested. Do not invent a production traffic target, assume that all consumers write databases or promise exactly-once business effects.

# Errors that name the cause

1 January 2027 · [Guide](../../sdk/README.md#when-a-subscription-cannot-run) · [Code](../../engine/recovery.go)

**Decision.** If a setting, a topic or a permission is wrong, Pillion says which one. The application, the receipt and the log all get the reason.

## Results

| What is wrong | Before | Now |
| --- | --- | --- |
| A subscription's topic does not exist | Open and silent, for good | Stops after ten seconds with `Kafka has no topic "orders"` |
| Publishing to a topic that does not exist | An unknown receipt | A rejected receipt with `UNKNOWN_TOPIC`, after about four seconds |
| No access to a topic or a consumer group | The cause was not named | Stops and says which of the two |
| Kafka refuses the credentials | The cause was not named | Stops and says so |
| An event cannot be read | `unrecognized record or writer` | The event's position and what is wrong with it, such as a missing header |
| A wrong setting | `invalid sidecar configuration` for all of them | The setting and what it may be |

The sidecar logs one line whenever a subscription ends. It shows whether the application left, the SDK will reconnect or somebody has to act. The [preflight job](../../deployment/confluent/README.md#preflight-rollout-and-rollback) lists missing topics before a rollout.

Pillion still never creates a topic. The test for this runs against a simulated broker that would create one for any client that lets it.

An event for a missing topic counts as rejected because it never left the sidecar. If it may have reached a broker, the receipt still says unknown.

## Safety checks

- `TestMissingTopic` and `TestLateTopic` run on simulated and on real Kafka. A topic that appears while the subscription waits is used without a restart.
- `TestAccessDenied` and `TestPreflightTopics` use simulated Kafka with sign-in and permissions.
- `TestOutageHidesNoTopic` checks that an outage is not mistaken for a missing topic.
- `TestConfigProblems` goes through 31 wrong configurations. Messages never repeat an address, because it could contain a password by mistake.
- `TestUnreadableEvents` and `TestEndedLog` check the texts for events and for the log.
- We broke twelve of the new rules on purpose. The tests noticed seven. We added checks for the other five, and now all twelve are noticed.

## Limits

- Not tested on a live Confluent Cloud cluster, which may answer differently when access is denied.
- The preflight job cannot tell whether an account may read or write a topic it can see.
- Not tested: a topic that is deleted while a subscription runs.

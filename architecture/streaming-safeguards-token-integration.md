# Streaming safeguards and email-token restoration integration

> [!IMPORTANT]
> This is a separate integration branch, not a dependency added to the main-targeted safeguards PR. The combined Rust/UI suites and all final lint, format, schema and build gates passed locally.

The integration pins safeguards `419d0bf86a64c7c527bd5c5f01df5f17ba60640d` and email tokenization `b4d7cea0eb6d77ad300d64276db6132d5f45a68d`. Its branch is `feat/streaming-safeguards-token-integration`. The existing upstream-backed tokenization branch remains unchanged. No main/dranik merge, upstream publication or deployment is part of this check.

Integration merge: [81976909](https://github.com/luxms/agentgateway/commit/81976909). Shared replay adoption and combined regressions: [950878bb](https://github.com/luxms/agentgateway/commit/950878bb).

## Preserved semantics

`request guards → tokenization → provider → response guards → restoration → client`

Tokenization issues request-scoped markers and restoration recognizes exact issued markers. Built-in email masking recognizes addresses in provider output. These remain distinct engines: restoring an issued marker intentionally returns the original address to its caller after response guards. There is no implicit final client-egress reinspection.

The supported tokenization surface remains Chat Completions. Existing choice, text/tool and request identity rules stay in force. Combining the features does not admit token restoration for Realtime, Responses, Messages, GenerateContent or signed content that was previously excluded.

## Narrow integration changes

- Resolve overlapping policy, local model merge, streaming dispatch and UI additions while retaining both features. Preserve explicit Buffered and provider/model tokenization precedence.
- After a successful complete Buffered guard decision, pass sanitized replay bytes through the existing token restoration engine and collect the result within the response buffer budget and original absolute deadline. This preserves content and existing opaque/custom/legacy tool restoration even when guards inspect only messages; it does not opt into stricter ToolInput guard validation. A rejected response is not restored. Collector trailers stay separate and are reattached unchanged; the response is not restored twice.
- Incremental response guards still precede the existing streaming restorer.
- The restorer uses the same `streaming_replay::replace_data` helper as guarded replay. A checked allowance of original wire bytes + replacement data bytes + eight bounds the helper output, including its existing EOF delimiter. Decoder-confirmed framing and literal non-data metadata remain preserved. The helper does not own recognition, channel completion or request identity.

## Integration-only review items

These IDs describe compatibility work on this separate branch. They are not fixes claimed to exist in the main-targeted PR or existing upstream tokenization PR.

| ID | Change | Regression evidence |
| --- | --- | --- |
| INT-01 | Compose explicit Buffered with restoration after guards, preserving all existing text/tool channels, deadline, output bound and trailers. Avoid restoring only the guard adapter's narrower message view. | Actual HTTP cases in `llm_tokenization_safeguards.rs`: both modes, all seven existing fields, every marker split, real request/provider rejection controls, gated progress and restored-output overflow with a fitting control. |
| INT-02 | Reuse the bounded SSE data-line rewrite helper while preserving the restorer's EOF and non-data framing behavior. Adapt the email recognizer call to the shared trait interface without changing recognition. | Literal framing fixtures and every-byte Unicode transport partitions in `tokenization_tests.rs`, alongside the owning feature's existing restoration/channel/error tests. |

## Acceptance evidence

Local validation on 2027-01-01:

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,828 passed, 0 failed, 7 ignored, 19 harnesses**. Includes the owning feature's tests and **17 new integration cases** (15 HTTP, two unit). |
| Clippy with warnings and disallowed methods/fields denied | Passed with warnings denied. |
| Repository formatting | Passed. |
| Schema generation | Passed; output retains explicit Buffered and adds only the owning tokenization schema. |
| UI lint/typecheck/Biome/unit tests | Passed, **55 unit tests**. |
| UI browser suite and production build | Passed, **146 browser tests**. |
| Source snapshot | **698 Rust/manifest files** recorded; unchanged after all final gates. |

The HTTP fixtures use the marker actually issued in their request, replay every marker cut under both modes, check all seven existing restoration fields, distinguish a provider-invented email from an issued marker, and exercise request Reject/Mask before tokenization. Provider-paused fixtures demonstrate early Enabled delivery versus deferred Buffered headers. Restored-output overflow is paired with a fitting input/output control under the same existing 4,096-byte setting. The cancellation fixture proves combined pipeline teardown while the provider is held; it does not instrument the restorer's internal pending-token state. Independent source and test review found and corrected the narrower-message-view restoration bug before the final run.

Logs are `/tmp/streaming-safeguards-token-{full-tests,clippy,fmt,schema,ui-lint,ui-e2e,ui-build}.log`; the final manifest is `/tmp/streaming-safeguards-token-final-source.json`. Rust 1.100.0 was explicitly selected. UI checks used Node 26.13.0/pnpm 12.18.0 instead of pinned 26.15.0/12.29.0, with no tool/lockfile changes. Optional PostgreSQL/Keycloak/live-provider prerequisites were not enabled; tests use local peers and mocked browser configuration APIs. These results do not establish GitHub CI, live-provider or deployed behavior.

## Remaining limitations

> [!WARNING]
> These limits are not repaired by adopting a framing helper.

- Existing token restoration uses a data-only body adapter; incremental restoration does not gain trailer forwarding through this integration. Buffered restoration processes replay bytes separately and retains the collector's trailers.
- The existing streaming restorer lacks the complete-response restorer's signed-field skip. This integration does not establish signed-stream restoration safety; it preserves the owning streaming feature's behavior and records that limitation.
- The existing restorer checks unresolved marker prefixes at termination. It does not independently establish all protocol completion and signature guarantees supplied by admitted guard adapters; a clean EOF with no pending token is not a universal model-completion proof.
- Restoring complete response strings can allocate before the native adapter checks its accepted-output bound. The integration does not claim an allocation-preflight or process-RSS guarantee.
- Byte-preserving non-data fields, JSON/event limits, issued-marker semantics and guard ordering have different contracts. Sharing one helper does not make either consumer interchangeable with the other.

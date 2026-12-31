# Remote response guards in Buffered streams

> [!IMPORTANT]
> SG-26 is implemented and independently source-reviewed. Its final full Rust regression run passed; lint and UI gates are recorded in the [implementation evidence](streaming-safeguards-implementation.md#s3-increment--remote-buffered-guards-sg-26-and-model-armor-field-correction-sg-27). It extends the explicit YAML setting `streaming: Buffered`; it does not change `Enabled`, provide incremental remote masking, or introduce an automatic fallback.

## Implementation and previous gaps

[`AIProvider::process_streaming`](../crates/agentgateway/src/llm/mod.rs) collects translated client SSE through concrete Chat and native Responses adapters before returning response headers, retains the managed upstream body through guard evaluation, calls the shared ordered response-guard loop, and replays representable mutations. One absolute request deadline encloses collection, evaluation and replay, with an additional deadline check after synchronous work. SG-26 removes the former remote restriction in [`PromptGuard::validate`](../crates/agentgateway/src/llm/policy/mod.rs) after connecting the bounded remote execution path.

Before SG-26, `Some(text_limit)` bounded local regex replacement but disabled FailOpen for every bounded evaluation. Remote request serialization lacked the Buffered limit, remote reply limits could exceed it, and final replay was the only canonical mutation check. Simply admitting remote guards would therefore have left resource limits and intermediate mutation/logging behavior inconsistent.

The implementation reuses the existing evaluators and guard loop. It adds bounded remote I/O, a narrow Buffered response adapter and validation after each mutation. The SG-26 bounded path leaves ordinary complete-response and legacy window behavior unchanged. The separately tracked SG-27 correction recognizes the official Model Armor CSAM field spelling in the existing shared schema; it is not a new streaming capability.

## Supported remote capabilities

| Existing response guard | View sent to service | Existing outcomes retained |
| --- | --- | --- |
| Webhook | Positional choices containing role and `message.content` only | Pass, Reject, Audit, content replacement |
| Bedrock Guardrails | Scoped text blocks in the existing response visitor order | Allow, Audit, Reject, or anonymized text replacement when output count matches sent blocks |
| Google Model Armor | Existing scoped text joined by the adapter | Allow, Reject or Audit; the current integration does not apply sanitized response text |
| Azure Content Safety | Existing scoped response text for `analyzeText` | Allow, Reject or Audit; `detectJailbreak` remains request-only |

SG-26 originally admitted translated, streamed client Chat Completions with messages scope. SG-28 extends that shared execution path to native Responses with a separate canonical adapter and all-copy manifest; its separate local validation is recorded in the implementation plan. SG-32 and SG-34 extend the shared evaluator to native [Messages](streaming-safeguards-messages.md) and [GenerateContent](streaming-safeguards-generate-content.md), with separately validated protocol adapters and mutation restrictions. Realtime operations, tool scopes and unsupported stream representations remain outside this contract. Ordinary non-streaming behavior remains separate.

Webhook coverage is deliberately narrower than the canonical response: it does not receive refusal, reasoning or tool payloads through the existing choices contract. Other scoped text visitors can inspect the supported canonical message fields. Successful webhook inspection does not protect those omitted fields. Provider-specific blank-input behavior, assessment metadata, auth, forwarding and rejection configuration remain those of the existing adapters.

### Remote verdict completeness

A typed default is not evidence that a remote inspection completed. The bounded path distinguishes a decisive positive intervention from an incomplete negative result. Strict JSON/type validation remains required in both cases.

Model Armor recognizes the documented `csamFilterFilterResult` spelling as well as the existing spelling. A recognized positive filter preserves Reject/Audit despite a documented skipped peer; an aggregate-only positive that the existing evaluator cannot represent remains terminal, rather than becoming Allow. Without a recognized positive, failed/partial invocation, skipped or indeterminate filters and empty results cannot establish a successful negative inspection. It does not manufacture a known filter identity from an aggregate result. These checks follow the [Model Armor result schema](https://docs.cloud.google.com/model-armor/reference/rest/v1/SanitizationResult); they do not add sanitization/masking semantics.

Azure preserves a typed nonempty blocklist hit even when category analysis was skipped. Without that decisive result, the bounded validator checks the categories relevant to the configured thresholds, using all four categories for the default configuration. Empty or missing required analysis is terminal; duplicate categories cannot substitute for coverage. This preserves the documented [Azure blocklist short-circuit and category selection](https://learn.microsoft.com/en-us/rest/api/contentsafety/text-operations/analyze-text?view=rest-contentsafety-2024-09-01). Existing response-kind validation already requires `analyzeText` and rejects `detectJailbreak` on response guards; the latter remains request-only. SG-26 preserves that request/response distinction without a redundant Buffered-only check.

## Representable mutation contract

The original collected response supplies a stable protocol-specific replay manifest: Chat choice identities/order or native Responses item/part identities and repeated copies, original string-field positions and immutable metadata. A permitted mutation changes only existing supported string fields without changing the manifest. Choice count and identity, role, model, usage, finish reason and other metadata remain unchanged. No new field, reordered choice, tool payload, signed-content rewrite or unsupported snapshot is synthesized to accommodate a remote verdict.

Webhook choices have no choice-ID field. Their mapping is positional against the existing canonical choice order; replacement content does not supply a new choice identity. The Chat Buffered adapter checks returned choice count and roles instead of relying on the ordinary Chat setter, which ignores returned role changes. It also checks that content has an original replay position before applying positional content replacement. A returned empty string for originally absent content is left absent; it does not create a replay position. Non-string replacement shapes are rejected by the existing typed webhook schema. Refusal and reasoning remain unchanged by this webhook contract.

The native Responses adapter preserves the existing newline-joined webhook view of each message. Unchanged multipart choices remain unchanged; a changed choice requires exactly one original mutable output-text part. Refusal parts and metadata remain intact. A changed multipart view, new text in a refusal-only message, role/count change or mutation of annotated/encrypted text is not silently mapped. Exact prospective aggregate accounting occurs in each protocol adapter before assignment; the shared precheck only bounds returned choice text.

Bedrock's existing anonymization count check remains authoritative. A count mismatch produces its configured Reject outcome, rather than a successful mutation or service-outage error. Signed-field protection remains enforced. Model Armor and Azure do not acquire new mutation semantics merely because the response is buffered.

Each adapter’s `changed_fields` comparison in [`buffered_chat.rs`](../crates/agentgateway/src/llm/policy/buffered_chat.rs) or [`buffered_responses.rs`](../crates/agentgateway/src/llm/policy/buffered_responses.rs) validates **each applied mutation** before recording that guard's outcome or invoking the next guard. Final replay uses the same check. Valid earlier changes feed later guards; an invalid intermediate change cannot be repaired by a later guard to bypass the check.

Chat replay coalesces each changed string into its first original delta position and empties its covered later deltas, preserving original event metadata and all untouched wire bytes. It remains responsible for final serialized-output bounds. An unrepresentable or oversized mutation terminates inspection without returning original unmasked content.

## Minimal shared execution seam

A private protocol-specific Buffered `ResponseType` adapter wraps the native canonical response and its immutable replay manifest. The concrete `BufferedStream` enum selects Chat or Responses; it does not convert Responses through Chat or introduce another guard pipeline. It delegates existing message visitors and LLM extraction, provides bounded serialization through the existing limited writer, and implements the stricter positional webhook setter above. This requires no general `ResponseType` trait extension, second guard loop or provider-specific evaluator copy.

The shared response-guard loop accepts an optional post-mutation validator. Its single-guard path invokes this hook after mutation application and before `record_guardrail` or trip metrics. Buffered supplies a validator using the adapter's bounded canonical serialization/comparison; ordinary complete and legacy window callers supply none. Final replay is not used as a substitute for checking intermediate outcomes.

Provider outcomes and CEL rejection rendering continue through the existing shared functions. They retain original request context, the assembled response's model/usage context and configured forwarding headers. Context fields are not silently recomputed from each sanitized intermediate response; this follows the existing complete-response evaluation contract. Chat canonical context omits tool payloads; native Responses retains its known tool items, but messages guards exclude their text. Neither representation establishes tool-payload inspection.

## Logical byte limits and ownership

Let `B` be the effective Buffered response limit. Existing collected wire, semantic text, canonical JSON, event/field count and replay limits remain in force. Additionally:

- Remote request envelopes use a bounded writer before dispatch. The whole JSON envelope, including escaping and adapter overhead, must fit the chosen `B` limit; an oversized local request is not sent.
- Each remote reply is read under `min(B, its effective backend response limit)` before JSON allocation/typed conversion, including unknown-length and chunked replies.
- Bounded remote JSON rejects duplicate decoded keys, including nested/escaped-equivalent names, before deserialization into the existing provider type. Ordinary transport parsing is unchanged.
- Aggregate replacement text is checked against the operation allowance before applying remote text/choice mutations, including unchanged refusal/reasoning alongside replaced Webhook content. After application, bounded canonical validation checks encoding expansion and immutable shape before the next guard or Mask log.
- Native Responses checks aggregate expanded replacement-copy bytes before cloning them across snapshots, then rewrites every representable occurrence. Final changed SSE output is bounded through the existing replay writer. An intermediate valid canonical response does not guarantee the replay envelope fits.

These are component limits, not one combined RSS measurement. The original response, remote envelope/reply, replacement values and validated canonical serialization can coexist during an awaited guard. No detached task or unbounded replay queue is introduced. Request headers, parser/allocator overhead and configured policy objects are not implied to fit the text byte counter. A response limit is not a hard CPU-preemption guarantee for synchronous parsing or serialization.

The existing managed response owner remains alive through every remote await and verdict. Cancellation drops the outstanding remote future and the retained owner; collection EOF does not consume that owner. SG-29 continues collection after the first trailers frame until actual EOF, rejecting late body errors/data/duplicate trailers before invoking guards in either protocol. The shared loop publishes only outcomes actually reached before final content replacement or owner destruction. Failed per-guard mutation validation produces no Mask entry for that guard. A later replay failure remains a separate operation error; prior successfully validated guard outcomes are not a claim that sanitized bytes reached the client.

## Deadlines and failure-mode classification

The existing absolute Buffered request deadline covers collection, all remote calls, local rules and replay. Per-service timeout behavior can be shorter, but no remote request gets a fresh overall deadline that extends the operation. Exhausting the absolute deadline remains terminal with the existing request-timeout classification, including under configured FailOpen. Post-synchronous checks still prevent release after expiry; they do not preempt CPU work.

The bounded path uses the narrow `ServiceFailure` marker in [`remote_guard.rs`](../crates/agentgateway/src/llm/policy/remote_guard.rs), rather than failing open for every `anyhow` error. Its handling is:

| Failure or outcome | Handling |
| --- | --- |
| Classified service connection/DNS/unavailability, service timeout, or non-success service HTTP status | Honor the guard's explicit FailOpen/FailClosed setting; defaults stay FailClosed |
| Overall request deadline | Terminal; never FailOpen |
| Local auth/configuration/request construction, bounded serialization or local policy failure | Terminal; never reclassified as a service outage |
| Reply size limit, malformed/duplicate/schema-invalid JSON | Terminal in this new Buffered contract |
| Invalid mutation count/role/position, signed-field refusal, canonical or replay failure | Existing rejection where explicitly defined, otherwise terminal; never FailOpen |
| Valid remote Reject/Audit/Mask/Pass verdict | Apply existing verdict semantics; a positive intervention is not an evaluator failure |

Only classified transport error types receive the marker. A heterogeneous backend error is not marked wholesale: local pool errors, user-originated Hyper errors and body size violations remain terminal. Bare I/O failures during body processing are not assumed to be network failures. A remote response idle timeout or its per-hop body deadline is a service failure; the enclosing Buffered absolute deadline remains terminal. This classification is scoped to the bounded remote path, preserving ordinary nonstream/window failure handling.

New terminal diagnostics do not include prompt text, replacement text or raw remote error bodies. Existing configured provider reason/detail handling remains separate.

## Validation status and remaining gates

The SG-26 implementation connected the four transports, shared mutation hook, private Buffered adapter, effective-policy admission and UI descriptions. Independent source review found no remaining blocker after correcting timeout classification, prospective text accounting and provider verdict-completeness handling. SG-27's official CSAM field alias correction is tracked separately from this new bounded execution path.

Historical validation: the final full SG-26 Rust run passed **5,280 tests, with 0 failures and 7 ignored**. It includes 41 new provider-processing cases, eight HTTP cases, six transport-helper cases, two admission cases and the separate SG-27 parser test. Added evidence covers cancellation during a later remote await with owner logs/metrics, two calls sharing an absolute deadline, positional choices with noncontiguous indices, and CEL rejection context. The [stage report](streaming-safeguards-implementation.md#s3-increment--remote-buffered-guards-sg-26-and-model-armor-field-correction-sg-27) separates these from inherited collector/evaluator tests and unexecuted environments.

These SG-26 results are Chat-path evidence, not execution evidence for native Responses or live-cloud interoperability. SG-28 native mapping and SG-29 true-EOF tests passed their separate local gates recorded in the implementation plan.

The acceptance matrix below remains the review checklist. Some properties use inherited collector/evaluator tests; it is not a claim that every combination has a new remote HTTP fixture:

- Actual local mock-service calls for all admitted remote kinds: pass, Reject and Audit, plus Webhook and Bedrock representable masks. Check provider-specific details and configured rejection/CEL output rather than only status.
- Ordered local→remote→local and remote→remote guards: the next call receives prior validated mutations, later guards stop after rejection, logs/metrics retain the visited prefix.
- Split original deltas, multiple noncontiguous choice indices and changed fields; same sanitized text independent of transport partition. Untouched metadata, controls, trailers and no-op wire remain preserved.
- Webhook role/count mismatch, absent original content, wrong response shape, and Bedrock mismatch/signed restrictions. Invalid mutation prevents the next guard call and false Mask logging even under FailOpen.
- Exact outgoing envelope and incoming reply limits, JSON escaping/aggregate growth, duplicate decoded keys, malformed/schema-invalid replies and final replay expansion. Test smaller backend limits and chunked replies without Content-Length.
- Classified network/status failures under both failure modes, with local auth/configuration/bounds/mapping controls that cannot fail open. Verify ordinary complete/window behavior remains unchanged.
- A remote call that stalls or trickles beyond the absolute request deadline, multiple calls sharing one deadline, cancellation while awaiting a guard, and inner/outer owner-log observations through success, Reject and failure.
- Webhook request inspection proving content-only coverage and omission of refusal/reasoning/tool fields. Provider mock fixtures are not evidence of live cloud interoperability.

> [!NOTE]
> Final validation of this stage establishes only the scoped remote Buffered contract. Incremental remote/contextual guards, tool-scope handling, unsupported reasoning/annotation mutation, incremental native Responses and other native protocols, reversible-token integration and detector accuracy remain separate work.

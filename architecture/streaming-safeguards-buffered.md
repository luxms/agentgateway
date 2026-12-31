# Buffered streaming response guards

> [!IMPORTANT]
> This describes Chat Completions, native Responses (SG-28), native Messages (SG-32) and native GenerateContent (SG-34) on `feat/streaming-safeguards`. These implementations and the SG-29 true-EOF correction passed the local gates recorded in the implementation evidence; this does not establish CI, live-cloud or deployment validation. It does not certify every `Enabled` configuration or add protection to every LLM API. The separate [incremental guide](streaming-safeguards-incremental.md) describes the reviewed built-in streaming capabilities. Validation evidence and outstanding stages are tracked in the [implementation plan](streaming-safeguards-implementation.md).

## Why retain Buffered

Buffered remains an explicit option for rules evaluated against complete response text. Some regular expressions require arbitrary future context to preserve their ordinary matching semantics; for example, a greedy `secret.*END` match may change when another `END` arrives. The generic regex evaluator has no proven incremental release rule for arbitrary patterns. A fixed overlap cannot recover bytes already sent to the client.

This does not mean every regex-based detector needs whole-response buffering. Reviewed built-ins use dedicated incremental commitment rules and bounded candidate holdback in `Enabled`. They keep streaming when their detector/action/protocol combination is supported. Unsupported policies never silently switch to Buffered. Buffered also supports deciding the configured rejection HTTP status before any response headers are sent.

## Configuration

Set the YAML field `llm.policies.guardrails.streaming` to `Buffered`, and configure an absolute request timeout with `llm.policies.timeout.requestTimeout`:

```yaml
llm:
  policies:
    timeout:
      requestTimeout: 30s
    guardrails:
      streaming: Buffered
      response:
      - regex:
          action: mask
          rules:
          - builtin: email
  models:
  - name: example
    provider: openAI
```

The example shows the relevant fields; configure the provider credentials and model for your installation. The same `streaming` value is available in an attached AI policy's `promptGuard`. In the dashboard, choose **Buffered** in **LLM Guardrails → Edit streaming inspection**. The server remains authoritative for effective-policy validation.

Guard lists are additive. Global/model modes combine as `Buffered > Enabled > Disabled`; a model cannot weaken an inherited mode. Shared fragments are checked for intrinsic errors, then each model's combined guards are validated. For example, an inherited custom-regex mask that is unsupported by `Enabled` is valid only where the model promotes execution to `Buffered`. An unpromoted model makes that configuration invalid.

An explicit request timeout is required for the selected buffered streaming operation. An idle timeout alone is insufficient: a provider could keep sending small frames indefinitely. Ordinary non-streaming requests keep their existing behavior. With no response guards, ordinary HTTP streams do not acquire buffering or a new deadline requirement.

## Supported operation

The original cell is **streaming Chat Completions returned to the client**, with local regex/built-in rules and the remote guards below, in the `messages` scope. Each choice is kept separate, as are `content`, `refusal`, `reasoning` and `reasoning_content` fields. Guards use the existing complete-text recognizers and run in configuration order. A later guard sees changes made by an earlier mask.

[SG-37 adds local Chat ToolInput](streaming-safeguards-chat-tools.md) through the YAML guard `scope: [toolInput]` or `scope: [messages, toolInput]`. It assembles each function argument as one strict JSON value and inspects decoded string values only. Keys, numeric tokens, IDs and function names retain their original representation. Changed string tokens are escaped back into valid argument JSON; signed calls are immutable. Ordinary nonstreaming/raw-argument behavior is unchanged. [SG-40 extends this to native Responses](streaming-safeguards-responses-tools.md), using the same decoded-value helper for function arguments and plain strings for custom input. Its existing native ledger rewrites every delta and full snapshot copy; terminal replay order associates separate signature carriers with the correct call, including duplicate call IDs and expanded reasoning blocks. Other client tool formats, hosted tools and remote ToolInput remain unsupported. SG-38/39 separately add Enabled local built-in Chat sequences across messages and ToolInput; SG-41 adds Enabled native Responses function/custom input with terminal Mask fencing. Custom regex retains the Buffered requirement. Messages-only remote guards can coexist in the shared configured order. See the linked contracts for validation status and incremental follow-up.

Collection and inspection finish before response headers or content are returned. A rejection can therefore use its configured HTTP status. On success, unchanged events retain their original wire representation. A changed complete field is placed once in its first original delta; later fragments of that field become empty. Metadata, choice indexes, finish reasons, usage, SSE controls and trailers are preserved where representable. Valid cumulative usage snapshots may change; the last non-null snapshot supplies the supported completed message/response-metadata context.

SG-28 adds **streaming native Responses returned to the client**, using the same ordered guard loop and messages scope. Separate channels cover output text, refusal, reasoning text and reasoning summaries. The native ledger checks item/part identities and reconciles delta, done, part, item and terminal copies. Prefix-compatible snapshot-only text is inspected; contradictory or omitted copies fail. A valid `response.completed` or documented `response.incomplete` terminal is required, with the original status and incomplete reason preserved. Guard Allow means inspection succeeded, not that generation completed.

Native mutation rewrites every existing copy. Its earliest original nonempty occurrence owns the full transformed text; later append deltas become empty, while done/part/item/terminal snapshots repeat the transformed value. Empty initial placeholders remain empty; a changed originally empty field uses its first final snapshot. No-op replay stays byte exact. See the [native Responses contract](streaming-safeguards-responses.md) for identity, metadata and mapping restrictions. SG-31 separately provides the verified incremental Responses cell.

The [native Messages adapter](streaming-safeguards-messages.md) extends the same Buffered evaluator to client-facing Anthropic Messages. It assembles independent text/thinking blocks, preserves original block indices and cumulative usage, and requires a closed native lifecycle plus true EOF. Signed thinking and annotated text cannot be masked. Webhooks can replace existing mutable text blocks only; empty choices for tools/thinking must not become new text. Ordinary tool JSON and redacted thinking remain uninspected messages-scope exclusions. Hosted-tool, fallback and resumed blocks are unsupported in this cell. Unlike Responses, Messages has no final full-text snapshot: changed strings are coalesced into their original start/delta positions. Execution evidence for this extension is recorded separately from the earlier Chat/Responses results.

SG-34 adds [native GenerateContent Buffered inspection](streaming-safeguards-generate-content.md): candidate-index identity and exact visible/thought runs span chunk-local parts; signatures remain at their original locations and make continuous runs immutable. Actual EOF and coherent finish evidence precede evaluation. A changed webhook choice must map to one original mutable visible run. Native Gemini/Vertex SSE and no-alt JSON-array clients share this complete inspection path. Tools/media remain outside messages protection, and transcript/continuation shapes are unsupported. SG-36 separately implements the admitted incremental built-in cell.

SG-29 requires actual body EOF through the shared collector, also used by Messages. The collector retains one trailers frame and continues polling; a later body error, data or second trailers frame fails before any guard is evaluated. A valid trailers frame is replayed after sanitized data. Retaining the managed owner through EOF and evaluation remains unchanged.

> [!NOTE]
> Buffered replay changes the timing and segmentation of masked text. It is not incremental token-by-token inspection. First-byte latency includes the entire provider response and guard evaluation.

## Remote services

> [!IMPORTANT]
> The SG-26 remote extension is implemented on the feature branch. See the [remote contract](streaming-safeguards-remote-buffered.md) and the [local validation evidence](streaming-safeguards-implementation.md#s3-increment--remote-buffered-guards-sg-26-and-model-armor-field-correction-sg-27). Those SG-26 results cover the original Chat path, not new native Responses cloud fixtures. SG-28 native mapping and SG-29 lifecycle validation have separate local evidence in the implementation plan. This is not deployment or live-cloud evidence.

| YAML response guard | Inspection and mutation coverage |
| --- | --- |
| `webhook` | Receives role/content choices in canonical order. Can replace existing content strings; refusal/reasoning are not sent. Native Responses permits changed content only in one existing output-text part; an unchanged joined multipart view remains a no-op. Returned roles and choice count must remain unchanged. |
| `bedrockGuardrails` | Receives scoped text blocks. Existing anonymization requires one result per sent block; other interventions reject. |
| `googleModelArmor` | Existing scoped-text evaluation returns Allow, Reject or Audit. Sanitized remote text is not applied by this adapter. |
| `azureContentSafety` | Requires YAML `analyzeText` for response inspection. YAML `detectJailbreak` remains request-only. Supports Allow, Reject or Audit. |

Guards remain ordered. A remote guard sees preceding validated mutations. An invalid mutation terminates before that guard is logged as Mask or a later service is called. JSON requests and replies are bounded; reply parsing rejects duplicate keys and invalid shapes. Incomplete remote results cannot establish Allow merely because typed fields have defaults. A recognized positive finding remains decisive where the provider permits partial results or blocklist short circuits.

Configured YAML `failureMode: failOpen` applies only to classified service connection/status or per-hop body timeout failures. It cannot bypass malformed JSON, size/mapping errors, invalid configuration or the overall Buffered deadline. Missing and present-empty content are distinguished: an unchanged empty webhook view of an absent field stays absent; a service cannot create a new content location.

## Exclusions and failures

Tool arguments remain outside `messages` inspection. Chat tool arguments pass unchanged and are not assembled into its canonical guard context. Native Responses admits known function/custom-tool input lifecycles with identity/text-copy checks and preserves them unchanged; inclusion in its native canonical value does not make them protected message text. Do not use this setting to claim tool-payload sanitization. Remote support is scoped by the table above; it does not imply that every service inspects every canonical field.

Protected Anthropic, Gemini and Realtime streaming operations are rejected before provider dispatch. Realtime with request-only guards is also rejected under Buffered, because its request guard path is distinct from ordinary HTTP. Unrelated endpoints such as model discovery are not blanket-blocked.

Within Chat Completions, unsupported protected representations fail inspection: content arrays, audio transcripts, reasoning-detail items, message snapshots and non-null token log probabilities. The last can duplicate the original text outside the masked field. Signed reasoning cannot be mutated; signatures in unsupported locations are rejected. Duplicate JSON object keys (including escaped equivalent keys), invalid indexes, conflicting stable metadata, content after completion, malformed/truncated events and upstream body errors cannot produce a successful replay. Ambiguous JSON cannot be inspected using one value and then replayed with another content copy.

Within native Responses, unknown event/item/part families, nonempty log probabilities, contradictory snapshots and missing terminal coverage fail inspection. Annotation events and snapshot annotations mark their text immutable; annotation payloads themselves are outside the text view. Any observed encrypted/signed reasoning makes that item’s visible content and summary immutable for Mask, while unrelated plain message fields can still change. Known opaque tool payloads, hosted-tool families and additional native protocols do not acquire sanitization from this mode.

A detector rejection uses its configured rejection response. Local parsing, representation and resource failures fail the protected response; they are not remote-service failures eligible for `FailOpen`. Absolute deadline exhaustion uses the existing HTTP 504 timeout classification. An idle timeout or other upstream read error retains its existing classification.

## Resource and lifecycle limits

The effective response buffer limit, `B`, bounds collected post-translation client-facing SSE wire, final canonical/serialized representations and final replay. Tool-enabled Chat permits checked `2B` canonical staging before replacing stale original arguments, then enforces final `B`; this avoids rejecting a valid tool-shrink followed by message-growth transformation. Messages-only staging is unchanged. It does not impose a total original-provider transport budget or bound upstream frame allocations. Assembled text is bounded in aggregate. Masking checks each rule's predicted replacement size before allocating it, including intermediate expansions that a later rule might shrink. A final output-size check alone would not provide this guarantee. Native Responses additionally reserves the aggregate replacement bytes across all rewritten snapshot copies before cloning them, preventing canonical expansion from multiplying unchecked across repeated events.

For Chat, retained JSON events and choices are each limited to `max(1, B / 64)`; field associations are limited to `max(1, B / 16)`. The terminal marker consumes wire bytes but does not consume a retained JSON-event slot. Native Responses uses the same `max(1, B / 64)` bound for retained events, items and semantic fields, and `max(1, B / 16)` for text-copy positions; identity bytes and assembled semantic text are separately bounded by `B`. Messages uses `max(1, B / 64)` for retained events, blocks and text-copy positions, with assembled semantic text and retained native content each bounded by `B`. These are explicit logical-storage budgets, not a process-RSS promise: original bytes, parsed structures and bounded working copies coexist.

Remote request envelopes are serialized within `B`, including JSON escaping and adapter overhead. Remote replies use the smaller of `B` and their backend response limit, including chunked replies. Prospective replacements include unchanged fields in aggregate text accounting; each applied mutation must pass bounded canonical and immutable-shape validation before another guard. Final replay retains its separate output bound.

The operation uses the earliest admitted request/body deadline, without restarting it after upstream headers. It yields during collection/assembly and checks the deadline after synchronous evaluation and replay. Synchronous JSON parsing and regex matching cannot be interrupted mid-operation; a late result is refused rather than released.

The managed upstream body remains owned through the verdict. Existing provider-usage accounting can occur on a usage event before that verdict and is not intentionally delayed. Final cleanup and guard logging must not duplicate accounting. Cancellation drops local upstream work; this is not proof that a remote provider stopped inference.

## Verification

The established Chat test suite covers transport partitions and provider delta segmentation, separate choices/fields, exact unchanged wire, changed-field replay and escaping, bounded intermediate masks, sequential guard semantics, metadata and terminal validation, and body errors. Actual HTTP tests exercise delayed headers, masked/rejected split emails, selected-operation admission, absolute deadlines and local cancellation. Runtime tests inspect body ownership, guard logging/metrics and typed expired deadlines. See the [test plan](streaming-safeguards-tests.md) for commands, evidence and unverified environments.

SG-28 adds native fixtures against the complete Responses evaluator and all-copy wire assertions; SG-29 adds late post-trailer error/data/duplicate-trailer cases for shared collection and both runtime paths. Final local execution evidence for these additions is recorded separately from earlier Chat results in the implementation plan.

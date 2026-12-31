# Buffered streaming response guards

> [!IMPORTANT]
> This describes the initial Chat Completions implementation on `feat/streaming-safeguards`. It does not certify every `Enabled` configuration or add protection to every LLM API. The separate [incremental guide](streaming-safeguards-incremental.md) describes the reviewed built-in streaming capabilities. Validation evidence and outstanding stages are tracked in the [implementation plan](streaming-safeguards-implementation.md).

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

The initial cell is **streaming Chat Completions returned to the client**, with local regex or built-in `reject`, `audit` and `mask` response guards in the `messages` scope. Each choice is kept separate, as are `content`, `refusal`, `reasoning` and `reasoning_content` fields. Guards use the existing complete-text recognizers and run in configuration order. A later guard sees changes made by an earlier mask.

Collection and inspection finish before response headers or content are returned. A rejection can therefore use its configured HTTP status. On success, unchanged events retain their original wire representation. A changed complete field is placed once in its first original delta; later fragments of that field become empty. Metadata, choice indexes, finish reasons, usage, SSE controls and trailers are preserved where representable. Valid cumulative usage snapshots may change; the last non-null snapshot supplies the supported completed message/response-metadata context.

> [!NOTE]
> Buffered replay changes the timing and segmentation of masked text. It is not incremental token-by-token inspection. First-byte latency includes the entire provider response and guard evaluation.

## Exclusions and failures

Tool arguments remain outside this initial `messages` cell and pass unchanged. They are not assembled into its canonical guard context. Do not use this setting to claim tool-payload sanitization. Remote guard services are not admitted in Buffered mode yet.

Protected native Responses, Anthropic, Gemini and Realtime streaming operations are rejected before provider dispatch. Realtime with request-only guards is also rejected under Buffered, because its request guard path is distinct from ordinary HTTP. Unrelated endpoints such as model discovery are not blanket-blocked.

Within Chat Completions, unsupported protected representations fail inspection: content arrays, audio transcripts, reasoning-detail items, message snapshots and non-null token log probabilities. The last can duplicate the original text outside the masked field. Signed reasoning cannot be mutated; signatures in unsupported locations are rejected. Duplicate JSON object keys (including escaped equivalent keys), invalid indexes, conflicting stable metadata, content after completion, malformed/truncated events and upstream body errors cannot produce a successful replay. Ambiguous JSON cannot be inspected using one value and then replayed with another content copy.

A detector rejection uses its configured rejection response. Local parsing, representation and resource failures fail the protected response; they are not remote-service failures eligible for `FailOpen`. Absolute deadline exhaustion uses the existing HTTP 504 timeout classification. An idle timeout or other upstream read error retains its existing classification.

## Resource and lifecycle limits

The effective response buffer limit, `B`, bounds collected post-translation client-facing SSE wire, canonical/serialized representations and final replay. It does not impose a total original-provider transport budget or bound upstream frame allocations. Assembled text is bounded in aggregate. Masking checks each rule's predicted replacement size before allocating it, including intermediate expansions that a later rule might shrink. A final output-size check alone would not provide this guarantee.

Retained JSON events and choices are each limited to `max(1, B / 64)`; field associations are limited to `max(1, B / 16)`. The terminal marker consumes wire bytes but does not consume a retained JSON-event slot. These are explicit logical-storage budgets, not a process-RSS promise: original bytes, parsed structures and bounded working copies coexist.

The operation uses the earliest admitted request/body deadline, without restarting it after upstream headers. It yields during collection/assembly and checks the deadline after synchronous evaluation and replay. Synchronous JSON parsing and regex matching cannot be interrupted mid-operation; a late result is refused rather than released.

The managed upstream body remains owned through the verdict. Existing provider-usage accounting can occur on a usage event before that verdict and is not intentionally delayed. Final cleanup and guard logging must not duplicate accounting. Cancellation drops local upstream work; this is not proof that a remote provider stopped inference.

## Verification

The test suite covers transport partitions and provider delta segmentation, separate choices/fields, exact unchanged wire, changed-field replay and escaping, bounded intermediate masks, sequential guard semantics, metadata and terminal validation, and body errors. Actual HTTP tests exercise delayed headers, masked/rejected split emails, selected-operation admission, absolute deadlines and local cancellation. Runtime tests inspect body ownership, guard logging/metrics and typed expired deadlines. See the [test plan](streaming-safeguards-tests.md) for commands, evidence and unverified environments.

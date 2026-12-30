# Incremental built-in response inspection

> [!IMPORTANT]
> The first implemented capability on `feat/streaming-safeguards` is **one built-in SSN Reject rule on streamed Chat Completions message fields**. Other Enabled combinations still use the legacy window implementation. They do not inherit this capability's boundary guarantee. The [implementation plan](streaming-safeguards-implementation.md) records validation and remaining stages.

## Configuration and selection

Use the existing YAML setting `llm.policies.guardrails.streaming: Enabled` with exactly one effective response guard containing exactly one `builtin: ssn` rule and `action: reject`:

```yaml
llm:
  policies:
    guardrails:
      streaming: Enabled
      response:
      - scope: [messages]
        regex:
          action: reject
          rules:
          - builtin: ssn
  models:
  - name: example
    provider: openAI
```

Configure provider credentials and a model for your installation. The same existing fields are available through attached AI policies' `promptGuard`. In the dashboard, select **Enabled** under **LLM Guardrails → Edit streaming inspection**, then configure the response guard. The server selects execution from the complete effective policy and client operation before provider dispatch.

The client must request streamed Chat Completions. A provider translated into that client format is eligible; this is not certification of native Responses, Anthropic, Gemini or Realtime output. Ordinary non-streaming guards retain their complete-response behavior. No new timeout or public mode is required for this incremental capability. Existing request/body/idle timeout settings still apply.

Global and model guard lists are additive; mode precedence remains `Buffered > Enabled > Disabled`. Adding another response guard, another rule or a different action leaves this first capability. Other valid Enabled combinations still use the documented legacy windows during the staged migration. Existing validation still rejects unsupported streamed masks and non-message response scopes. The implementation never switches a selected incremental operation back to windows after a parsing, shape or budget failure.

> [!NOTE]
> [Buffered](streaming-safeguards-buffered.md) remains an explicit option for complete-response inspection, including arbitrary local regexes and masking. It is never selected automatically because incremental inspection fails. SSN masking and the other built-in detectors have separate implementation and proof gates.

## What is inspected and released

Choice indices are explicit. Each choice's `content`, `refusal`, `reasoning` and `reasoning_content` is a separate text channel. Text from independent choices or fields cannot form a synthetic SSN. Signed reasoning may be inspected because this rejection-only path does not rewrite it. Tool payloads and vendor metadata are outside the messages scope and remain uninspected.

The engine uses the existing SSN recognizer and its five patterns, rather than a copied regex set. Those patterns recognize ASCII digit sequences of 9, 10 or 11 bytes with Unicode-aware word boundaries. This implementation preserves their current accuracy, including their false positives; it does not validate real-world SSN issuance or number structure.

For each channel the engine retains unresolved text and its actual preceding Unicode scalar. A match at the temporary end of an available delta remains provisional. A following letter, digit, underscore, combining mark or joiner can change the boundary decision. A genuine choice finish or `[DONE]` supplies a real end of text; transport EOF without semantic completion does not.

Before semantic completion, a conservative commitment frontier stays at a UTF-8 boundary at or before `observed_end - 11`. Every possible SSN starting before that frontier already has its complete body and real right context. The same regex engine sees the true left context through an offset-aware search. Candidate state retains at most 18 bytes including UTF-8 alignment and the preceding scalar.

Original SSE events remain ordered. An event can be released only when all its protected text ranges are committed. The engine releases the consecutive ready prefix; another choice, usage record or SSE control cannot overtake a blocked event. Harmless text can reach the client before provider completion. One idle channel may hold later events, and exhausting the pending-state budget fails the stream rather than releasing unresolved text.

No successful rejection-only output is reserialized: unchanged JSON, comments, SSE controls, multiline data, BOM and line endings retain their bytes. `[DONE]` stays held until framing and EOF validation succeed. Trailers follow the final released data.

## Failures and lifecycle

A finalized SSN match discards held originals and emits the existing guardrail error event. The configured rejection body, including `rejection.bodyExpression`, remains supported. Once HTTP headers have been returned, the gateway cannot change them to the configured rejection status; this is a stream error rather than an atomic complete-response rejection. Harmless text already released remains visible.

Malformed/truncated SSE, duplicate decoded JSON keys, invalid choice identity, conflicting stable metadata, content after completion and unsupported protected representations terminate inspection. Unsupported representations include content arrays, audio, reasoning-detail items, message snapshots and token log-probability copies. The shared Chat classifier has the same accepted input set as Buffered; invalid model/service-tier/role types are rejected earlier, before incremental release.

Parser, representation, budget and upstream errors are not detector matches and do not produce a regex Reject verdict. A successful Allow is recorded only after actual nonempty text inspection and successful semantic termination. Cancellation and never-inspected metadata-only responses do not fabricate Allow. A finalized match records one Reject result. Existing provider usage accounting remains separate and may occur before the final guard outcome.

## Resource bounds

The effective response buffer limit `B` bounds each SSE event through the existing decoder. The shared transport wrapper retains at most `4 * B + 8` raw bytes; one received upstream frame is separately held by reference. This is not a bound on upstream frame allocation or process RSS, and it is not a total-response-size limit.

The incremental engine separately limits pending event records and lifetime choices to `max(1, B / 64)`, retained channels to `max(1, B / 96)` and outstanding field associations to `max(1, B / 64)`. Stable metadata, role/signature metadata, finish reasons and the current usage snapshot share a bounded encoded-byte accounting budget of `B`, checked before retaining another copy. Finished choice identities remain bounded and cannot be reopened.

Text processing advances in UTF-8-aligned portions of at most 4 KiB. The single shared scheduler yields after its work quota; ready queues and terminal channel completion are drained in bounded steps. JSON parsing of one bounded event remains synchronous. Committed events and field associations are retired, allowing safe responses much longer than `B` without retaining the full response.

## Review and tests

The release gate compares incremental results with the unchanged complete SSN recognizer and the Buffered path. It includes every SSN delta cut and HTTP byte split, Unicode left/right contexts, provisional ends, interleaved choices and fields, exact unchanged wire, progressive HTTP delivery, head-of-line retention, explicit budgets, terminal errors, cancellation and truthful guard outcomes. Passing this gate for SSN Reject does not complete incremental masking, email/phone/card/SIN proofs, ordered rule composition or additional native protocols.

# Native Responses streaming safeguards

> [!IMPORTANT]
> R1 is implemented as SG-28 on the feature branch and locally validated; see the [stage evidence](streaming-safeguards-implementation.md#s5-increment--native-responses-buffered-reference-sg-28-and-real-eof-sg-29). This document also defines the remaining S5 delivery contract. Explicit YAML `streaming: Buffered` support for native Responses is the first behavioral reference. Verified incremental `Enabled` support remains the next required delivery; there is no automatic switch to Buffered and no claim that current legacy Responses windows satisfy this contract.

## Source baseline and reuse

Before SG-28, the planner in [`proxy/httpproxy.rs`](../crates/agentgateway/src/proxy/httpproxy.rs) admitted Buffered only for streamed Chat Completions. [`AIProvider::process_streaming`](../crates/agentgateway/src/llm/mod.rs) applies guards after provider-to-client format translation. SG-28 extends that format dispatch explicitly; a JSON object that happens to contain a `response` property is not protocol detection.

[`responses::Response`](../crates/llm/src/types/responses.rs) already implements `ResponseType`, including message text, refusal, reasoning summary and reasoning content visitors, usage/context extraction and remote-guard conversion. Use this native response model as the complete-guard reference. Preserve raw JSON separately for wire fidelity: typed conversion must not discard unrecognized metadata from replay.

The existing Responses IR reader is unsuitable as an inspection boundary. [`read_stream.rs`](../crates/llm/src/conversion/ir/responses/read_stream.rs) deliberately tolerates unread events and `[DONE]` without a final response; [`decode.rs`](../crates/llm/src/conversion/ir/responses/decode.rs) drops reasoning in some conversions. The generic IR text events also do not retain all original item/part identities. Do not route a native Responses stream through Chat or this lossy IR merely to reuse the Chat inspector.

Reuse these existing components directly:

- `SseDecoder`, strict duplicate-key `streaming_json`, bounded JSON writer and `streaming_replay::replace_data`.
- The complete ordered guard loop, bounded remote transports, mutation validator hook, request snapshot and absolute deadline.
- For the incremental delivery, existing `ChannelState`, ordered guard pipeline, rejection-precedence ledger, bounded work scheduling and managed upstream-owner lifecycle.

The first shared extraction is a small bounded SSE envelope/record owner with two immediate consumers, Chat and Responses. It provides bounded collection, common wire-range records, trailer handling and bounded replacement replay. Each concrete protocol adapter retains its own collected state. Protocol ledgers and mutation manifests remain concrete. It does not become a generic event bus or a replacement provider IR. Preserve existing Chat acceptance and exact no-op wire in this extraction.

## Protected view and explicit exclusions

The target scope is streamed client Responses messages: `output_text`, `refusal`, reasoning summary text and reasoning text. The [Responses streaming reference](https://developers.openai.com/api/reference/resources/responses/streaming-events) defines separate delta, done, part, item and terminal copies; inspecting deltas alone does not cover that view.

Known non-message items, initially ordinary function/custom-tool items, may be preserved as opaque messages-scope exclusions with bounded identity/lifecycle validation. Their arguments and results are not inspected by a messages guard. Enumerate the supported item/event families; the native `ResponseType` supporting other tools does not by itself admit every hosted-tool, image/audio, delegation or future event shape. Tool-scope inspection is a later capability, not an implication of this step.

Unknown JSON event types or unknown message/part shapes fail the protected operation. Known bounded progress metadata and explicitly admitted tool lifecycle events can pass unchanged. Do not recursively search arbitrary JSON strings as a substitute for classifying their meaning, and do not silently drop unknown data. Ordinary unprotected passthrough behavior is unchanged.

Nonempty log probabilities can carry alternate/raw tokens; the first cell rejects those protected shapes. Annotated text, including the known `response.output_text.annotation.added` metadata event and snapshot annotations, can be inspected by Reject/Audit; annotation payloads themselves remain outside the text guard view. Validate the annotation event identity/index and mark the referenced text immutable. Mutation of annotated text is not yet representable because offsets and copied annotation text may become invalid. The adapter must detect that restriction before the ordinary Responses visitor clears annotations. Supporting offset-preserving annotation rewrites requires separate evidence.

Encrypted/signed reasoning remains opaque. Its visible summary/content may be inspected, but if any observation marks a reasoning item encrypted or signed, Mask cannot mutate that item's plaintext or summary. Other message fields may still be masked while the reasoning item remains unchanged. This intentionally strengthens the existing complete visitor, which currently treats summaries as unsigned. Preserve each original opaque value, including permitted in-progress-to-final ciphertext changes; never remove encryption/signatures or claim to inspect ciphertext.

## Identity and lifecycle ledger

Introduce a concrete private `ResponsesEventState` and a small field-copy manifest. A semantic channel key includes:

- original `output_index`;
- the established item identity and kind;
- `content_index` or `summary_index`, kept in distinct namespaces;
- field kind: output text, refusal, reasoning text or summary text.

Use the output slot as structural identity, with item IDs as checked bindings. Item snapshots cannot omit a previously established nonempty ID; supplied tool names/call IDs are consistency-bound within the metadata budget. A nonempty ID cannot silently move between slots or change within one slot. If compatibility permits empty IDs, they are scoped placeholders checked within their own slot, never a shared global key. Interleaved arrival of slots is supported; a final output array cannot compress away missing slots and thereby change indices.

Each channel records observed original length/text, lifecycle state and concrete copies. Use a small destination enum for delta, text/refusal done, content/summary part, output item and terminal-response field locations. Each entry points into a retained event ordinal and typed structural indices; avoid a general JSON-pointer transformation framework.

A snapshot is a copy, not automatically new semantic text:

1. An added item/part with nonempty supported text initializes that channel.
2. Deltas append only to an open channel.
3. A done or enclosing snapshot equal to current text supplies another copy without re-evaluation.
4. A prefix-compatible snapshot may supply a previously absent final-only suffix. That suffix is inspected once before its snapshot is eligible for release.
5. A shorter, contradictory or kind-changing snapshot fails. A finalized channel cannot receive new delta text; later enclosing copies must agree.

Support final-only content, refusal and reasoning without fabricating an earlier delta. Validate item/part indices, role/type, response ID/model and applicable lifecycle transitions. Preserve sequence numbers; when present, require coherent monotonically increasing event order rather than contiguous numbers. Do not sort the wire or accept conflicting duplicate sequence numbers to repair an invalid stream.

A final `response.completed` or `response.incomplete` response supplies the native canonical value. Its output array must cover every observed item/field with matching identities and text; it can also introduce final-only supported fields that are inspected before release. Prior text followed by terminal `output: []` is a protected-mode inconsistency, not permission to omit that text from the guard view. Historical permissive translation fixtures remain translation evidence; add explicit protected acceptance/rejection fixtures instead of silently changing them.

The shared SSE decoder returns data by default. SG-28 adds opt-in capture of the last effective event name through the existing decoder path without creating a second framing parser. Accept an absent name, the gateway writer's generic `event: event`, or a name matching JSON `type`. Reject contradictory typed names. Control-only records, BOM, comments and line endings remain lossless.

## Terminals, errors and provider status

Done-text or done-item events finalize fields/items; they do not establish response success. A completed/incomplete item in a progress snapshot closes that item too. One equal explicit item-done copy may follow; duplicate explicit done events, later deltas and status reopening fail. Accept documented `response.completed` and `response.incomplete` as terminal generation states only when the nested status agrees and all retained copies reconcile. Preserve `incomplete_details`, including `max_output_tokens` and `content_filter`; safe inspection of partial output must not relabel the provider result completed. An incomplete terminal can close inspection while its nested item still reports `in_progress`; this differs from an explicit `output_item.done` or a completed terminal. Preserve that partial status rather than requiring a normal done event that never occurred.

A guard Allow means the admitted content was inspected successfully. It is independent of whether the provider completed generation or stopped with an explicit incomplete result. Usage, status and incomplete reason remain visible and unchanged.

`response.failed`, provider `error`, unsupported terminal status, contradictory copies, malformed data and premature EOF are inspection/provider failures. Buffered returns a bounded sanitized pre-header error, never an uninspected original error payload or a fabricated guard Reject/Allow. Incremental terminates with an explicit native error and cancels upstream; already released safe prefixes cannot be recalled. Keep provider-failure evidence distinct from detector outcomes.

Require the terminal event plus actual transport completion. An optional following `[DONE]`, comments and one trailers frame are accepted. Poll the body through EOF even after trailers, propagating a later body error and rejecting data or duplicate trailers after them; `[DONE]` alone cannot complete this protected protocol. No second response or data mutation is permitted after the terminal. Background/resumed streams that lack the preceding state are not supported by this initial operation contract.

## Buffered implementation seam

Concrete initial files/APIs:

- `policy/buffered_sse.rs`: extract the existing borrowed-body bounded collection and exact wire record/replay mechanics; used immediately by `buffered_chat.rs` and `buffered_responses.rs`.
- `policy/buffered_responses/events.rs`: strict lifecycle/channel/copy classification over original JSON, with explicit budgets and EOF validation. Cover reasoning-summary events missing from the current minimal typed stream enum without expanding that enum solely for inspection.
- `policy/buffered_responses.rs`: native canonical assembly, immutable raw manifest, `BufferedResponsesGuardResponse` adapter and replay through the shared SSE envelope.
- `policy/mod.rs`, `llm/mod.rs`, `proxy/httpproxy.rs`: explicit Responses format admission/dispatch and reuse of the complete guard loop. UI describes the two admitted protocols and per-protocol limits.

The bounded adapter delegates native context extraction and follows native text visitation order, while protecting signed/encrypted or annotated fields before mutation. Its post-mutation validation allows only existing supported text locations. It rejects identity/role/type/count/order/status/usage/tool/opaque-metadata changes before logging Mask or invoking another guard. All original copies of an allowed change are rewritten: deltas, scalar done fields, parts, items and terminal response. No-op replay remains byte exact.

For a changed channel, select its earliest original text-bearing occurrence as the emission owner. Usually this is the first delta, but a nonempty added snapshot or a final-only field can own emission instead. Place the sanitized whole value there and empty later append deltas; subsequent done/part/item/terminal copies carry the same sanitized whole value. Earlier empty added structures stay empty. This coalescing intentionally moves already-buffered text into one original occurrence without adding events or duplicating the added prefix plus later deltas. Reject any shape whose existing positions cannot represent that result.

Webhook mapping needs a native-specific restriction. The existing getter joins output-text parts with newlines, while its setter replaces the entire message content vector and discards refusal/annotations. Preserve the getter's messages-only positional contract, but permit a changed webhook message only when it maps to one original mutable output-text field. An unchanged multipart joined result can remain a no-op. Reject ambiguous multipart mutations, new text for a refusal-only item, role/count changes and metadata loss. Local rules and scoped cloud text visitors can still address distinct native fields in their established order.

SG-26's prospective Choices accounting subtracts getter text length from visited text length; native joined separators make that formula unsuitable. Move exact prospective accounting into the bounded positional adapters before assignment, keeping a coarse shared bound on returned choice text. Both Chat and Responses adapters must retain aggregate accounting for unchanged fields. Do not add a new public trait framework for this concrete difference.

Keep the translated managed body alive through collection, guards, validation and replay. Preserve the absolute request deadline and SG-26 service-failure classification. The same deadline spans multiple remote calls; no silent mode change, fresh operation timeout or detached evaluator is introduced.

## Resource and incremental ownership contract

Buffered retains existing limits on total wire, canonical/semantic text, event/position counts, each serialized mutation and replay output. Charge every snapshot copy and manifest entry; deduplicated semantic evaluation does not make repeated wire text free. Apply checked arithmetic before growing tables or output. These are logical component limits, not an RSS guarantee.

The next incremental delivery shares this Responses ledger and copy manifest, not a second Responses classifier. Reuse the existing transport scheduler and detector/pipeline engines through a concrete protocol-view/key seam. Add a native key and copy-destination representation; do not clone the large Chat body wrapper or recognizer logic.

The incremental scheduler distinguishes fresh text from a repeated copy. Fresh text feeds the same all-five built-in Mask/Reject/Audit engines and configured-order ledger. A done/final-only suffix is fresh input; a duplicate snapshot is not another guard invocation or verdict. Snapshot release depends on the referenced channel's inspected/transformed frontier and known metadata restrictions, and rewrites every repeated field consistently.

Exact final-copy reconciliation requires retained evidence. The first incremental native cell may retain bounded original/transformed channel text plus the bounded copy manifest until enclosing snapshots are validated. It still releases safe deltas progressively; it is not Buffered mode. Its total retained semantic/snapshot budget must be explicit, and it may fail closed on a long response whose mandatory final snapshot exceeds that budget. Do not claim Chat's unbounded-total streaming behavior or a digest-based equality proof that has not been implemented. Future compaction can replace this evidence only with an equally exact replay/reconciliation design.

Late encryption or annotations can invalidate a prospective mutation. Therefore hold an affected reasoning/annotated channel until its item metadata establishes whether rewriting is permitted; unrelated plain message channels can progress. A first incremental release must not rely on discovering an unsupported signed shape only after modified bytes escaped. Provider-error handling, provisional rejection drain, sparse abort telemetry and one active resumable Card/Phone workspace retain their existing contracts.

## Delivery boundaries and acceptance matrix

**R1: complete native reference.** Land shared SSE collection/replay mechanics with the strict Responses ledger and Buffered native adapter as one useful change. Admit local rules and existing remote kinds only after their native mapping restrictions are exercised. Run Chat regression evidence to prove the extraction preserves its current behavior. No `Enabled` capability cell changes at this boundary.

**R2: verified incremental native delivery.** Reuse the ledger/copy manifest with the existing bounded scheduler, all five built-in recognizers, ordered/multiple guard semantics and transformed-input pipelines. Tests compare complete native evaluation and Buffered native output against incremental output for every admitted field/action combination. Admit cells explicitly; legacy arbitrary-regex/remote windows retain their limitations and never masquerade as verified incremental protection.

**R3: remaining S5 extensions.** Broaden tool scopes, annotations/log-probability handling, additional item families, signed reasoning policies, resumed/background operations and other native protocols with separate proofs. These remain part of the broader goal; R1 alone is not completion of native streaming safeguards.

Required tests, with executed evidence recorded separately:

| Area | Required cases |
| --- | --- |
| Fields and copies | All text/refusal/reasoning/summary delta, done, part, item and terminal locations; added nonempty text; final-only fields; repeated equal copies; suffix-only final completion; contradictory/truncated copy rejection |
| Identities | Multiple interleaved items/parts, same index in distinct namespaces, wrong ID, ID reuse, slot change, duplicate done, delta after done, sparse terminal output, empty-ID policy and real gateway-translated Responses |
| Lifecycle | Completed and incomplete max-token/content-filter results; matching status/reason; failed/error; EOF without terminal; DONE-only; duplicate/post-terminal data; trailers and optional DONE after a valid terminal |
| Privacy | Sensitive values present only in done/item/terminal snapshots; every copy sanitized; annotation events/snapshots make their text immutable, annotation payloads remain outside the text view, nonempty logprobs rejected; encrypted reasoning unchanged while ordinary text masks; attempted encrypted-summary/content mutation rejected |
| Ordering | All five built-ins, ordered duplicate rules, mixed/multiple Mask/Reject/Audit guards, created/destroyed token boundaries, configured first rejection, visited-prefix logs, cancellation during pending Card/Phone and earlier unresolved guards |
| Remote mapping | Content-only webhook view, unchanged multipart no-op, single-part mask preserving refusal, ambiguous changed multipart rejection, cloud per-field order, intermediate invalid shape stops later guard, CEL rejection context |
| Partition and wire | Every relevant UTF-8/JSON/SSE split, LF/CR/CRLF/BOM/multiline data, named/generic/absent event field, controls, exact no-op bytes, bounded changed replay, parser ambiguity/duplicate keys |
| Budgets and cancellation | Raw/canonical/snapshot/manifest/transformed output limits, long repeated snapshots, exact limits/escaping, multiple remote calls sharing deadline, owner/log ordering on error/cancel, single pending workspace and fair row/drain scheduling |
| Compatibility | Existing Chat tests unchanged; ordinary unguarded native passthrough unchanged; no protected native API promotion from JSON guessing; no automatic Buffered fallback |

Follow [`crates/llm/AGENTS.md`](../crates/llm/AGENTS.md): use golden tests for translation/wire changes and focused state-machine tests for invariants. Historical permissive converter fixtures are not sufficient guardrail security oracles. The final review must distinguish current implemented cells, intentional safety refusals and remaining unsupported behavior.

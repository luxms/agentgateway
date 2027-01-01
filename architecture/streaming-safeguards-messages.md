# Native Messages streaming safeguards

> [!IMPORTANT]
> M1 explicit YAML `streaming: Buffered` is implemented as SG-32 and locally validated on `feat/streaming-safeguards`; see the stage evidence. M2 incremental `streaming: Enabled` reuses this ledger and is locally validated as SG-33; see the stage evidence. No automatic fallback changes the selected mode.

Tracking: [issue #4](https://github.com/luxms/agentgateway/issues/4) and [draft PR #5](https://github.com/luxms/agentgateway/pull/5). Keep the [review map](streaming-safeguards-review-map.md) and [stage evidence](streaming-safeguards-implementation.md) synchronized with executed tests and published commits.

## Shared components and native boundary

The selected **client format** is `InputFormat::Messages`, after the existing provider conversion in [`AIProvider::process_streaming`](../crates/agentgateway/src/llm/mod.rs). Cover native Anthropic, Vertex Anthropic and the actually supported Chat/Responses/Bedrock-to-Messages writers through that same boundary. A provider name alone does not prove coverage; tests must invoke the selected route and conversion.

Use the existing SSE decoder, strict duplicate-key JSON reader, bounded wire collector/replay, complete ordered guard loop and absolute request deadline. M2 must reuse the shared committed stream scheduler, detector states and ordered pipeline. Do not introduce another body wrapper or send native Messages through a lossy conversion IR for inspection.

[`messages::Response`](../crates/llm/src/types/messages.rs) provides the complete guard view, usage/context and existing remote-guard conventions. Its generic webhook setter writes text into every block; the bounded adapter must constrain this operation before assignment. The existing [Messages IR reader](../crates/llm/src/conversion/ir/messages/read_stream.rs) tolerates unknown or malformed content for conversion; it is not a strict protected-stream validator.

## Identity, content and completion

Maintain one response identity and a map keyed by original block index. Each block has a fixed kind and open/closed lifecycle. Permit interleaved arrival and unique noncontiguous indices: Messages has no terminal full content-array snapshot to contradict a sparse index map. Assemble canonical content in sorted raw-index order, retain an explicit index-to-slot mapping and preserve every raw wire index. Never concatenate separate blocks for detection.

The initial messages-scope cell inspects text and visible thinking. Ordinary `tool_use` JSON input is bounded and structurally validated but excluded from messages guards; redacted thinking remains opaque. Hosted tools, fallback blocks, resumed/incomplete blocks and unknown content families require separate capability work. Ordinary unprotected passthrough does not acquire these restrictions.

Require one `message_start`, compatible block-start/delta/stop transitions, coherent message-level deltas and `message_stop`, followed by actual transport EOF. A nonnull, nonempty stop reason must precede `message_stop`; preserve unknown string reasons rather than erasing them through a typed enum. Initial block text and subsequent fragments form one channel. Pings and non-content wire metadata remain unchanged. A block stop closes that channel, not every other block. Preserve supplied stop reason, stop sequence and usage; cumulative usage updates replace supplied counters rather than being added. Omitted counters retain their preceding values. Do not fabricate completion on a missing stop or on provider error. `pause_turn` alone is not an incomplete-block/resumption condition.

The [native streaming specification](https://platform.claude.com/docs/en/build-with-claude/streaming) describes the event sequence and late thinking signatures. The [citation specification](https://platform.claude.com/docs/en/build-with-claude/citations) uses a singular `citation` object in a `citations_delta`. The repository's typed delta currently has a defaulted plural vector, so using that type alone would miss the official payload. Validate the concrete native event without silently discarding it or broadening unrelated conversion behavior in this stage.

Signed thinking and annotated text can be inspected but cannot be changed safely by this adapter. Mark them immutable before complete guard evaluation. In M2, known immutable Mask matches use the configured rejection semantics; late signatures/citations after a changed prefix terminate with an inspection error before releasing incompatible metadata or a success terminal. This does not mean the signature itself or citation payload is scanned. Earlier released safe content cannot be recalled.

## Buffered mutation and replay

Keep the managed translated body alive through collection, guard execution and final validation. Apply the existing complete pipeline in configured order, including bounded remote guards and CEL rejection context. Later guards see preceding valid mutations. Validate after each mutation and before recording it or calling the next guard.

Only original mutable protected string locations may change. Identity, type, role, block order/count, usage, stop metadata, tool values, citations and signatures remain unchanged. Webhook choices preserve the existing positional getter contract, but changes are allowed only for existing mutable text blocks. Unchanged empty choices for thinking, tools or opaque blocks must not manufacture text. Reject count/role changes and unrepresentable edits.

For each changed channel, put the whole inspected result in its first original supported string position and empty later append fragments. An originally empty text string can own a representable webhook replacement. Preserve the complete evaluator's existing rule semantics, including its exclusion of zero-length regex matches from Mask replacements. Do not add events or duplicate initial block text. Preserve all other data and SSE envelope fields through the shared replay helper. A no-op result must be byte exact, including comments, line endings and event names.

All retained wire, semantic text, parsed metadata, block/copy counts, intermediate mutations and serialized replay remain bounded by documented response-buffer components. A limit or deadline failure never releases held originals or switches modes. Trailers do not establish EOF; late errors/data/duplicate trailers fail before replay.

## Incremental execution

M2 uses the same strict native ledger to classify new text, block closure and newly immutable channels. Concrete Messages key/location/protocol cases extend the existing committed inspector. Preserve ordered guard settlement, candidate boundaries, one-time cross-fragment mask projection, audit reachability and cooperative Card/Phone work. No second detector or scheduler implementation is required.

An earlier Mask guard can still reject on later immutable content. Its first positive mask therefore does not settle rejection precedence before a later Reject guard. Wait for the earlier guard's final reachable outcome; abort telemetry must exclude speculative downstream outcomes, as in the native Responses path.

Messages has no mandatory final full-text copies, so it does not need a duplicate of the Responses transformed-snapshot archive. Retain only the source/changed-state evidence needed for lifecycle, late metadata and correct pending-event projection. Bound every retained component. Valid ordinary text must make progress before block/message stop when the selected recognizer has committed it.

The concrete shared ledger uses explicit Buffered versus incremental retention. Incremental blocks retain metadata, empty protected-string placeholders and checked lifetime source offsets; classified text refers to the pending original event. Do not append a complete string merely to clear it afterward or mix serialized metadata charges with text-retirement subtraction. `content_block_stop` supplies an explicit finish key even though it contains no new text. Retire each consumed copy descriptor after handing its destination to the scheduler. Lifetime block-count limits remain explicit; ordinary released text may exceed the per-operation pending budget.

Canonical assembly remains Buffered-only. Metadata checks previously enforced by native canonical deserialization must still run in incremental inspection, without exposing placeholder text as a fabricated complete response or guard context. Native error rendering selects a concrete protocol variant: Responses retains its sequence rules, while Messages uses its nested error object. Both keep the existing managed reporter and HTTP lifecycle.

Use the native Messages error shape for post-header failures, with the existing semantic-error reporter and clean HTTP EOF so the payload remains deliverable. No fake `message_stop`, successful completion or fabricated guard outcome may follow an inspection failure. Header-delayed Buffered rejection retains the configured HTTP status; incremental status is already committed.

## Required evidence

- Native complete-oracle and ordered-guard parity for every admitted detector/action over text and visible thinking; per-block isolation, nonempty starts and all relevant semantic/transport splits.
- Exact no-op wire; changed-wire reassembly and canonical text; preserved non-content fields, tool JSON, signatures, citations, stop reasons and cumulative usage.
- Duplicate/unknown/malformed events, illegal identity/lifecycle transitions, terminal tails, exact limits, expansion, cancellation and owner lifetime.
- Remote no-op/mutation positional mapping, rejection priority/CEL and partial failure outcomes through the shared evaluator.
- Actual HTTP delayed headers for M1, early release for M2, representative native/translated routes and native failure payload delivery over HTTP/1.1 and HTTP/2.
- Independent architecture/test review and required Rust/UI gates against final source identities. Source inspection, unit tests, mock-provider HTTP, local full suite and GitHub CI are separate evidence.

Messages does not complete S5. Gemini/Vertex-Gemini, decoded tool JSON scopes, Realtime request mutation and terminal-copy handling, token-restoration helper integration and recognizer accuracy remain explicitly open.

## M2 implementation

The incremental mode adds `streaming_messages::MessagesInspection` as a concrete adapter to the existing committed inspector. The shared native ledger retains only metadata and empty protected-string placeholders, with checked lifetime source offsets. Text destinations and source ranges are drained after each event; block stops explicitly finish detector channels. Changed channel flags allow a later signature or citation to stop incompatible output without retaining original or transformed whole-response text.

The native Messages and Responses variants share the same ordered guard settlement and body scheduler. Messages emits its nested `event: error` object for post-header rejection or inspection failure. Inspection failures notify the managed owner before the error frame and then finish HTTP normally, preserving error delivery without a fake success terminal. The complete Buffered path continues to collect and inspect the full response.

> [!NOTE]
> Source/test review and the local full-suite gates passed. The SG-33 review-map entry links the isolated runtime/UI commits and regression evidence. This does not establish live-cloud or deployment validation.

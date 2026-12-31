# Streaming safeguards

Maintainer quick reference: [fix list and review map](streaming-safeguards-review-map.md).

> [!IMPORTANT]
> **Target architecture, with staged implementation.** The base `main` revision `bca645ec` supports `streaming: Disabled | Enabled`. This branch adds limited [Buffered Chat Completions, native Responses, Messages and GenerateContent](streaming-safeguards-buffered.md) and [incremental SSN/SIN/card/email/phone Reject/Mask](streaming-safeguards-incremental.md) capabilities. The broader incremental guarantees below remain targets. Containment fixes and narrow verified cells do not make every Enabled configuration safe at every boundary.

This design was prepared with substantial AI assistance and independent agent review. Implementation status and release gates belong in the [implementation plan](streaming-safeguards-implementation.md); acceptance criteria belong in the [test plan](streaming-safeguards-tests.md).

## Problem and scope

At the planning base, streaming guards operated on flat text windows. Transport boundaries could change evaluation, independent output channels could be combined, and an overlap of already released text could not prevent disclosure of an unresolved sensitive prefix. A streaming mask could also be discarded, while oversized or uninspectable events could bypass evaluation. The [review map](streaming-safeguards-review-map.md) distinguishes delivered fixes from remaining work. Correcting these faults requires explicit inspection and release decisions, not a larger buffer alone.

The goal is correct enforcement of configured rules over declared semantic fields. It is not exhaustive PII recognition across every API, opaque payload or real-world identifier format. Keep existing request guards, recognizers, protocol parsers and response models. Add the smallest local state and protocol adapters needed to inspect and mutate streams correctly.

## Modes and compatibility

The proposed policy field remains `llm.policies.guardrails.streaming` in YAML, or `streaming` in the corresponding stored guardrails policy:

| Value | Target contract |
| --- | --- |
| `Disabled` | Default. No streaming response inspection. Ordinary request/non-streaming response behavior remains separate. |
| `Enabled` | Progressive inspection for explicitly supported detector/action/scope/protocol combinations. Reject/mask rules withhold unresolved sensitive candidates until their decision is stable. |
| `Buffered` | Explicit bounded collection and whole-response inspection before returning headers or content, followed by sanitized SSE replay. Delays first byte until completion and evaluation. |

The existing setting also gates Realtime WebSocket request and response guards. Disabled skips that guarded WebSocket path; ordinary HTTP request guards are independent. S1 did not repair Realtime terminal-copy or request-mutation gaps. The subsequent [RT1 implementation](streaming-safeguards-realtime.md) addresses those existing paths, with passing local gates; it retains legacy response windows. RT2 below adds verified prefix protection only for the explicitly admitted built-in text/transcript cells.

There is no public best-effort mode, automatic enablement or silent fallback from Enabled to Buffered. Arbitrary regex and remote contextual guards are Buffered-only unless a separate contract establishes incremental commitment. Buffering does not automatically support arbitrary remote mutations: the result must be representable in the selected client protocol.

For live Enabled responses, an eventual rejection cannot retract previously released harmless content. After headers have been committed, rejection ends the stream with the applicable protocol error and drops the local upstream body; it cannot change the HTTP status or prove that remote inference stopped. Buffered mode can return the configured rejection status because evaluation precedes response-header commitment. A body wrapper running after a 200 response is returned cannot implement that guarantee.

Keep existing Enabled/Disabled spellings and Disabled default. Existing unsafe combinations receive actionable diagnostics and an explicit migration choice; do not silently preserve a bypass or change latency. During staged delivery, distinguish the existing Enabled implementation from the target verified contract. Do not declare a combination verified until its release gate passes.

Compile the effective plan after policy merge. Existing guard lists are additive, so merge modes monotonically: `Buffered > Enabled > Disabled`, preserving the existing Enabled/Disabled behavior. Expose the effective value and source in the UI. Validate intrinsic configuration errors independently from execution capability: a global fragment may become valid through more restrictive model attachments. Validate known effective attachments transactionally; check dynamic protocol choices before the provider call.

Use one capability definition for configuration, runtime and UI: client protocol × mode × scope × guard/action × mutation support. Distinguish unsupported protected operations from endpoints outside this guard family's advertised coverage. Do not disable `/models` or unrelated API families merely because a guard is configured. Realtime compatibility is decided for the selected operation, not because WebSockets might exist on a route.

The response policy now carries a request-specific `StreamingResponseGuardPlan`, including the admitted absolute deadline for Buffered. This replaces the former streaming boolean. Buffered dispatch is distinct from the old SSE-window and WebSocket paths.

Explicit Buffered messages inspection uses protocol-specific Chat Completions, native Responses, Messages and GenerateContent adapters and supports the existing Webhook, Bedrock, Model Armor and Azure response guards through the shared ordered evaluator. Bounded remote I/O and per-mutation replay validation apply before logging Mask or calling the next guard. Webhooks inspect content only; Model Armor/Azure do not gain text replacement. See the [remote Buffered contract](streaming-safeguards-remote-buffered.md) for field coverage, failure modes and validation limits. This does not enable incremental remote masking. SG-28 adds native Responses identity and all-copy reconciliation for completed or documented incomplete responses; its local validation and remaining limits are recorded in the implementation plan. SG-29 makes both Buffered collectors wait for actual body EOF after trailers, rejecting late errors, data or duplicate trailers before guard evaluation. See the [Responses contract](streaming-safeguards-responses.md). SG-31 separately implements native Responses incremental built-in inspection through the shared scheduler and strict ledger; its local validation and remaining limits are recorded in the implementation evidence. SG-32 adds explicit Buffered native Messages with independent text/thinking blocks, cumulative usage and constrained immutable/Webhook handling; see the [Messages contract](streaming-safeguards-messages.md). SG-33 adds incremental Messages through the shared committed pipeline. SG-34/36 add Buffered/incremental GenerateContent with candidate/run identity, signature preservation and actual-EOF completion; see the [GenerateContent contract](streaming-safeguards-generate-content.md). Broader scopes and media/continuation protocols remain open; the Realtime text/transcript cells are delivered by RT2 below.

The incremental plans support one messages Regex Reject guard containing any nonempty set of the SSN, Canadian SIN, credit-card, email and phone built-ins, or an ordered nonempty sequence of those built-ins using Mask, for streamed client Chat Completions. Mask preserves raw order and duplicates; see the [ordered Mask contract](streaming-safeguards-ordered-masks.md). Mask initially supports content/refusal and rejects nonempty reasoning; unsupported Mask combinations or protected streaming client APIs fail explicitly. Multiple messages guards containing only the reviewed built-in Reject rules share scanner work and preserve configured rejection/log precedence through bounded suppression and continued inspection; see the [multiple-guard design](streaming-safeguards-multiple-guards.md). Multiple pure built-in Mask guards share the ordered pipeline with guard-tagged stages and factual partial-output accounting; see the [Mask guard contract](streaming-safeguards-mask-guards.md). Mixed built-in Mask/Reject/Audit sequences and singleton/pure Audit use the same tagged pipeline and central settlement ledger; see the [mixed-guard contract](streaming-safeguards-mixed-guards.md). A candidate Reject suppresses output while earlier guard outcomes settle; completed Audit probes retire globally. Any Mask retains the content/refusal-only capability. Custom/remote Enabled Reject/Audit policies retain the disclosed window implementation until their own capability and migration gates pass. `GuardedSseBody` has one transport scheduler with separate window and commitment engines; `ChatEventState` supplies shared structural validation to the incremental and Buffered consumers.

SG-37 adds explicit Buffered local Chat `toolInput` inspection through the [decoded argument contract](streaming-safeguards-chat-tools.md). It uses the same ordered guard loop, strict call identity and string-token replay, preserving untouched numeric lexemes and signed metadata. General regex remains eligible here. SG-40 adds [Buffered native Responses function/custom input](streaming-safeguards-responses-tools.md), sharing decoded JSON leaves and the existing native copy ledger. SG-38/39 separately admit Enabled built-in Chat sequences across messages and ToolInput through shared scoped stages and sealed-value jobs; other native client tool cells require separate gates. This does not change the ordinary opaque nonstreaming argument visitor or promise sanitized provider-content logs.

SG-41 adds Enabled native Responses function/custom ToolInput through the [native tool contract](streaming-safeguards-responses-tools.md). It reuses the shared scoped pipeline; semantic Mask hits wait for terminal signature association, every copy is reconciled, and native message/tool transformed histories share a bound. Other native tool protocols and arbitrary incremental regex remain outside this capability.

RT1 implements four existing Realtime repairs, with passing local execution gates: actual bounded native request mutations (SG-42), complete strict WebSocket messages and protected-only extension negotiation (SG-43), response-owned all-copy containment and targeted cancellation (SG-44), and scoped writer lifecycle with bounded teardown (SG-45). Completed text retires and later complete copies receive full reinspection. That RT1 checkpoint did not add response Mask or verified release frontiers. [RT2](streaming-safeguards-realtime-incremental.md) now delivers progressive built-in Mask/Reject/Audit, configured-order settlement and exact effective-backend admission (SG-46–48), with passing local gates. Realtime Buffered, audio privacy and native tool-input inspection remain unsupported.

## Correctness invariants

1. The same logical SSE events produce the same reconstructed content and verdict under all HTTP-frame partitions. If the provider changes delta segmentation, finalized detections/masks still agree; whole-event retention may change how much harmless prefix arrives before a later rejection. No unresolved sensitive candidate prefix may escape reject/mask enforcement.
2. Choices, candidates, output items, content blocks, tool calls and content kinds have distinct channel identities. Never concatenate independent channels for detection.
3. Observed, inspected, committed and released positions are distinct. Release cannot cross the stable commitment frontier of any active stage for that content.
4. A buffer end is not a semantic field end. Preserve real left context and unresolved right context; slicing must not manufacture word, start or end boundaries.
5. Decoded does not mean inspected. Oversize events, malformed protected content, exhausted budgets and evaluator failures never count as Allow. Explicit remote-service failure policy remains separately identified and observable; it cannot excuse local parser or release failures.
6. Preserve event order and non-content metadata. Inspect or sanitize every relevant content copy, including final snapshots. Signed/encrypted content is not silently rewritten or claimed to be inspected plaintext.
7. Failure is terminal for the affected response. Held original content cannot appear on subsequent polls or terminal replay. Trailers follow body data.
8. Retention and asynchronous work have limits and cancellation paths. Exhaustion fails the protected operation; it never downgrades inspection. Audit allows successfully inspected content by design and records its findings.

## Minimal implementation structure

Keep these responsibilities local to the existing policy/streaming area; the names below are illustrative private types, not a new framework:

| Responsibility | Proposed shape |
| --- | --- |
| Effective mode and support | `GuardExecutionPlan` and a compact capability table; validated after merge and carried through routing. |
| Lossless protocol views | Original JSON/raw frames plus selected field paths, `ChannelId`, append/end/snapshot/control semantics and signed status. |
| Recognition and commitment | Per-channel retained candidate/context, absolute offsets, finalized spans and stable frontier. |
| Ordered delivery | `PendingEvent` queue with field-to-source mappings, mutation projection and byte/event/channel budgets. |
| Lifecycle | Incremental body state machine and explicit pre-header Buffered collector using the same views and representability rules. |

Reuse the existing SSE decoder. Follow the terminal-state, trailer and cooperative-poll patterns in [stream serving](../crates/llm/src/conversion/ir/stream/serve.rs). The existing conversion IR is not a lossless intermediate format for this job: its identity model and intentional field dropping do not preserve arbitrary passthrough events. Do not route all traffic through a new universal IR merely to apply guards.

Extract small transport/channel/protocol helpers only when a second concrete consumer needs the same behavior. Share decoding, field identity, bounded event retention and lifecycle mechanics where their contracts agree. Keep a known-marker restoration engine separate from a recognizer engine: detecting possible sensitive text and restoring an exact issued token have different commitment rules.

## Candidate recognition and guard ordering

Neither a 1024-byte trigger nor a 256-byte overlap proves safe release. Each enabled built-in needs a recognizer-specific commitment rule equivalent to its complete-text semantics. Retain unresolved candidates with their real predecessor until a genuine following boundary or channel end settles the decision. Whitespace-only splitting is insufficient because supported values can contain spaces and punctuation.

Card/SSN/SIN syntax may permit bounded lookahead, but temporary endings and validator behavior must be tested. A 16-digit run followed by more digits is not finalized merely because a delta ends. Email's current regex is unbounded; cap unresolved candidate retention and fail closed on overflow rather than truncating it. A new standard-address length restriction is a separate recognizer semantics change. Phone segmentation uses whole-candidate optimization: maximum final number length does not bound future influence on earlier segmentation. Hold the complete candidate until its boundary; count UTF-8 bytes separately from regex character repetitions.

**Preserve sequential guard semantics.** Guard N evaluates the semantic output of guards 1 through N−1, as in the existing non-streaming pipeline. A later rule may match a replacement label, or no longer match an earlier masked value. Do not evaluate every guard against original input and union the resulting ranges; that would change precedence, rejection and audit behavior. Coalesce overlapping detections within an individual recognizer evaluation using its existing rules.

The event projection uses original wire-content positions, while subsequent guards see transformed content. Maintain an explicit edit/source map between these coordinate spaces, including replacements spanning events. The pipeline commitment frontier must account for downstream stages seeing changed text, not just take independent minima over original-input scans. If a sequence cannot yet be projected and committed correctly, keep that combination unavailable for Enabled; Buffered is an explicit alternative when its complete pipeline can be represented. No silent original-input semantics shortcut is permitted.

## Release, tools and repeated content

Initially retain complete events until all protected fields they contain are committed. An event may mix committed and unresolved channels, creating head-of-line retention even with small per-channel tails. Count the entire ordered queue and fail closed on exhaustion. Event splitting is a later protocol-specific optimization.

For masks spanning deltas, emit a replacement once at its first affected content position and remove covered text from subsequent positions. Preserve valid empty deltas, metadata and JSON escaping. Replacement lengths must not be confused with original offsets. Buffered mode must sanitize both deltas and terminal snapshots before replay; inspecting an assembled copy and replaying original bytes is incorrect. Reject remote transformations that change cardinality/identity/structure in ways the adapter cannot represent.

Tool arguments form separate channels. Buffer a bounded complete JSON value until semantic completion, decode JSON-in-JSON, inspect supported values and re-encode correctly. Escaped and literal representations of the same string have the same result. Initially support string-value masking where representable; do not replace a number with an unquoted label or silently change its JSON type. Numeric values, keys and schema-aware coercion need explicit capabilities.

Terminal snapshots must agree with previously inspected content where the protocol promises that agreement. Rebuild from canonical protected content when possible; otherwise evaluate the bounded snapshot and verify consistency. Include retained canonical content in budgets. Never strip a signature to permit mutation.

Realtime has its own response-ID lifecycle. RT1 keeps a block in force through text-done and aggregate response-done events and suppresses the whole blocked terminal payload. Allowed full copies receive inspection; completed histories retire and later complete copies are reinspected without claiming lifetime byte equality. Request masks change actual native outgoing fields, and unrepresentable mutations fail before forwarding. Local test, lint, formatting and schema gates passed. RT2 replaces legacy window release and future-guard precedence for the admitted built-in sequences, with independent WebSocket runtime and HTTP 101 tests. Other custom/remote Enabled policies retain their disclosed window limits.

## Tokenization integration boundary

The base revision for this work has no email-tokenization implementation. This branch does not import or rewrite that feature as an incidental dependency. Its source and successful marker-boundary behavior remain preserved on their owning feature branch. Resolve helper adoption in a separate integration checkout and branch; do not import the whole feature into this main-targeted change or update a branch backing an existing upstream PR as a side effect.

The [isolated compatibility branch](https://github.com/luxms/agentgateway/blob/4114d196/architecture/streaming-safeguards-token-integration.md) now verifies shared replay-helper adoption and combined Enabled/Buffered behavior, with final local Rust/UI gates passed. It is published separately; this branch still does not contain tokenization. Inherited restoration limitations are documented there.

The integration retains the feature's established relative ordering:

`request guards → tokenization → provider → response guards → restoration → client`

This shows the relevant privacy stages, not every existing request transformation. Response guards inspect provider output before restoration; deliberately restored original values can therefore reach their caller. A separate final client-egress policy would be an explicit new behavior. Do not silently move guards after restoration or claim restored data has been rechecked. Run the tokenization branch's restoration/channel/split tests after any shared helper extraction.

## Limits and observability

Account for event-line bytes, retained wire and decoded content, pending events, channels, candidates, complete tools, total Buffered response and evaluation deadline. These are accounting dimensions, not a demand for one YAML knob each. Prefer a small set of measured existing/consolidated budgets. Document exact units and inclusive limits; payload limits alone do not establish a process RSS ceiling.

Check admission before retaining large frames or parsing unbounded JSON. Apply backpressure and bound concurrent evaluations. Disconnect, timeout, rejection and exhaustion clear held content and cancel local upstream work; dropping an HTTP body alone does not prove the remote provider stopped generation.

Distinguish detection reject/mask/audit from inspection error and explicit remote-service fail-open. Report rule/protocol/reason without raw sensitive text. Provider error bodies, logging privacy and unadvertised API families remain separate coverage decisions.

## Source anchors

The relevant implementation areas at the planning base are [policy definition/evaluation](../crates/agentgateway/src/llm/policy/mod.rs), [streaming wrapper](../crates/agentgateway/src/llm/policy/streaming_guardrails.rs), [effective policy merge](../crates/agentgateway/src/types/local.rs), [runtime dispatch](../crates/agentgateway/src/llm/mod.rs), [policy storage](../crates/agentgateway/src/store/binds.rs), [proxy routing](../crates/agentgateway/src/proxy/httpproxy.rs), [SSE decoder](../crates/llm/src/parse/sse_decoder.rs) and [Realtime parsing](../crates/agentgateway/src/parse/websocket.rs). These links identify existing code, not completed proposed capabilities.

# Ordered built-in masks in streamed Chat Completions

> [!IMPORTANT]
> SG-22 implements the scoped ordered Mask path with local source, body, HTTP and UI regression evidence recorded in the [implementation plan](streaming-safeguards-implementation.md#sg-22-local-validation--2026-12-31). These checks do not certify other protocols or the wider safeguards goal. `streaming: Buffered` remains an explicit YAML choice, with no automatic fallback.

## Scope and semantic contract

The target is one messages-scope Regex response guard under the YAML setting `streaming: Enabled`, with an ordered, nonempty list of built-in Mask rules. The reviewed detectors are SSN, Canadian SIN, credit card, email and phone. Content and refusal remain independent channels for each Chat Completions choice. Nonempty reasoning fields retain the existing unsupported-Mask diagnostic; tool payloads and vendor metadata remain outside messages scope.

Every rule inspects the text produced by the preceding rule. This is the existing complete-response behavior in `policy/mod.rs::apply_prompt_guard_regex_with_limit`. For example, masking SSN before Email changes `123456789@example.com` to `<SSN>@example.com`; reversing those rules produces `<EMAIL_ADDRESS>`. Unioning matches found independently in the original text would give the wrong result. Rule order and duplicates must therefore survive compilation and execution, even when the selected detector set is identical.

The capability carries the raw Mask sequence separately from the canonical Reject set. Its internal representation is `VerifiedBuiltinGuard.ordered_mask: Option<Arc<[StreamingBuiltin]>>`: `None` preserves existing singleton/Reject execution; an ordered sequence selects `CommittedChatInspection::new_ordered_mask`. Effective-policy admission and runtime consistency checks must compare the sequence, not only the deduplicated detector set. No new public streaming mode or detector algorithm is introduced.

## One semantic chain inside the existing body

`streaming_channel.rs` supplies an ordered Mask channel backed by existing singleton scanner states. `streaming_committed_chat.rs` retains the original event ownership, shared ready queue and bounded replay. `streaming_guardrails.rs` continues to own the only SSE decoder, upstream body and terminal lifecycle. There is no stack of response bodies or second transport scheduler.

Each stage has its own input offsets, scanner state and pending source edits. Only text committed by that scanner can be projected into the next stage. Intermediate pieces retain their original field owner while their byte offsets belong to the current stage. The source ranges of a later stage must never be interpreted as original-provider offsets.

For a nonempty original field, its monotonically increasing channel source endpoint is sufficient as an owner identifier. The original event registers that endpoint before feeding text. A replacement marker belongs to the field containing the first replaced byte. Covered continuation fields can consequently produce an empty string; this is a completed output, not a missing field. Already-empty fields preserve their existing handling.

The projector shares the existing ordered edit traversal with the singleton path, emitting unchanged source slices and ordinary marker bytes. Unchanged `Bytes` slices can transfer ownership without copying text. Generated markers are inspected by every later rule as normal text. The actual `>` delimiter progress established in [SG-21](streaming-safeguards-delimiters.md) enables later stages to release markers while an earlier email or card component continues growing. No marker is an opaque exemption from inspection.

## Field barriers and terminal completion

A field-end barrier carries ownership bookkeeping through the stages. It is not a regex boundary, whitespace, EOF or a request to finish a detector. A stage forwards a barrier only after projecting all preceding text for that field. A downstream scanner may need later fields to settle earlier text, so barriers can remain pending across provider events.

Final-stage barriers determine which original fields have complete projected output. An original event becomes releasable only when all of its protected fields are ready and the existing consecutive-event ordering permits release. Final output is placed into the original JSON fields through the bounded JSON/SSE replay helpers. Untouched events retain their original wire representation.

A channel's genuine completion propagates stage by stage: finish the upstream scanner, drain its projected text and barriers, then finish the next scanner. Choice finish, DONE and EOF use this same sequence. DONE retains the existing final framing barrier; trailers follow all sanitized data. An error discards held originals rather than replaying them.

Long open components must emit one marker at their original start, suppress later covered fragments, and retain only the state necessary to recognize extension or closure. A released field cannot lose the component information needed to suppress a later field. Conversely, closed components and completed owners must retire promptly.

## Cooperative scheduling and ownership

The existing pending-channel mechanism drains actionable downstream work before admitting more upstream source. A pipeline waiting for future provider text is not actionable work: it must allow the outer body to read another event, rather than spin or prevent the needed lookahead from arriving.

At most one Card drain or Phone evaluation is owned as pending work at a time across the operation. Finish continuation must resume the next stage only after the current operation has drained. Phone continues to yield after each actual dynamic-programming row, including terminal processing. Card raw-candidate batches retain their bounded resumption. The existing outer poll work limit also applies to projection and barrier progress; serialization remains bounded by the existing event/output limits, not a claimed fixed-duration quantum.

Cancellation drops the pipeline, queued pieces, pending scanner and retained upstream owner. It must neither invent a new inspection verdict nor emit held original text. A Mask outcome already recorded for previously released sanitized output remains valid. No background scanner task or independent cancellation protocol is needed.

## Resource contract

Let `B` be the existing operation text/working budget. The pipeline must charge all retained scanner text, queued intermediate piece bytes and completed-but-unreleased field output across every stage and channel. Finite scanner temporary context/tail reservations remain part of the actual working check. Phone retains its separately derived single-workspace allowance. These are logical component limits; shared `Bytes` backing allocations, allocator capacity, JSON parser internals and process RSS are not implied to equal these counts.

Admission must reserve space for queued source as well as the scanner that will consume it. A bulk feed may use a proven conservative allowance; a boundary fallback must use a complete UTF-8 scalar and check actual resource requirements before mutation. Retrying already-mutated scanners, accepting a large feed that only fails because its future bytes occupy workspace, or multiplying `B` by the number of stages is not permitted.

Queued slice backing also needs a bounded geometry: newly owned text slabs are at most the existing 4096-byte feed quantum; later stages create only slices of those slabs or static marker fragments. With a global fragment-count limit, retained backing storage is bounded by that count times 4096, even when a tiny slice pins a whole slab. This is a conservative additional storage bound, not a claim that slice lengths measure allocated bytes. Whole-field allocations must not enter these queues as arbitrarily large backing slabs.

Projection transfers ownership transactionally. Compute consumed source, emitted bytes and metadata changes before committing the transfer. A marker split across several source owners must not fail merely because bookkeeping temporarily charges the marker before removing all covered source from the same committed prefix. Static markers still count as logical text. Actual output expansion or retained-candidate exhaustion terminates inspection; it does not select Buffered.

While Card owns an immutable pending context of `C` bytes, projection preserves up to `C` additional bytes for its replacement tail. If a transfer cannot preserve that reservation, its preflight returns without mutation and the scheduler continues the same Card drain. Projection retries after the context retires. This is an explicit conservation invariant; current integration tests do not establish an external failure caused by spending that reservation.

The helper regression deliberately supplies a smaller temporary allowance to the real pending pipeline, proves deferral leaves all owned state unchanged, then resumes under its original valid allowance and compares output with the complete ordered Mask oracle. It certifies the defer/retry transaction, not the reachability of that constrained allowance in the current body scheduler.

A pending Phone target is distinct from a live candidate workspace. Each channel caches its actual charge, and checked aggregate deltas preserve accounting through owner release. Tests compare reported and actual charges; no reproduced live-workspace overwrite is claimed.

Raw rule duplicates consume real stage metadata. Before constructing the per-channel scanner vector, calculate the checked nominal stage charge from the raw sequence length and the existing per-scanner charge. If one chain cannot fit, reject before allocation. Do not retain the Reject-set `max(1, ...)` shortcut for an unbounded raw sequence. Derive channel capacity from the checked nonzero charge rather than introducing a new public stage-count setting.

Pieces, field barriers and retained edits also need shared count limits across all stages and channels. Moving a barrier to a later stage should transfer its charge. Original retained event JSON and raw/prepared SSE bytes continue to use their existing, separate limits; pipeline accounting must not hide those original copies or count them as inspected transformed text.

## Admission and review gates

1. **Semantic integration:** runtime chain, stage-local offsets, original owners and terminal propagation are implemented together. No unused generic pipeline framework is introduced. Singleton paths and complete recognizers remain regression oracles.
2. **Bounded execution:** byte/count checks occur at actual ownership transitions; duplicate stage admission is checked before allocation; downstream scheduling progresses under long open components. The shared pending operation is observable in tests.
3. **Explicit admission:** only the supported one-guard builtin Mask shape selects the pipeline. Effective merged configuration, actual client format, UI persistence and runtime capability consistency agree. Unsupported combinations cannot silently select a weaker path or Buffered.
4. **Regression evidence:** focused source/body/HTTP tests, full relevant Rust checks and UI checks pass before the capability is described as implemented. Record executed results in the implementation plan rather than inferring them from source review.

Required tests include:

- All 25 detector pairs against the actual complete ordered-rule/Buffered oracle; the SSN/Email order witness; duplicate and three-stage sequences.
- Semantic field/delta splits independently of HTTP byte partitions, Unicode boundaries, multiple choices, refusal, empty fields and covered continuation fields. A field barrier must not manufacture a match boundary.
- Provider-gated early marker delivery through every downstream detector for long open Email and Card components, followed by later sensitive text. Verify marker-once projection and eventual state retirement.
- Shared text and metadata exhaustion with exact error categories; small-buffer grouping parity where the same retained work fits; raw duplicate chains that exceed metadata capacity before scanner-vector allocation.
- Actual Phone-row yielding across duplicate stages and terminal processing; no overlapping pending Card/Phone workspaces.
- A test-only state snapshot at real accounting checks, separating scanner bytes, queued bytes, final-output bytes and piece/barrier/edit counts. Cancellation must be exercised after observing an actual pending Card drain, not inferred from candidate counts or from a later Phone row.
- Malformed input, duplicate keys, late reasoning, cancellation and trailers have new ordered-chain fixtures. Oversized-input and upstream-error behavior retains the existing shared-body regressions; those cases were not newly parameterized over ordered chains. No invented successful verdict or replay of originals is permitted after terminal failure. Final Mask reporting follows changed wire prepared for release, not merely an intermediate replacement.

> [!NOTE]
> This step does not complete the wider safeguards goal. Separate pure Mask guard outcomes are specified in [SG-24](streaming-safeguards-mask-guards.md); mixed-action response guards still require ordered verdict/logging semantics; pure multiple Reject guards are covered separately by [SG-23](streaming-safeguards-multiple-guards.md); custom/contextual regex and remote guards need their explicit capability contracts; tool JSON, terminal snapshots and additional native protocols remain separate work. This design concerns one-way built-in masking, not reversible email-token restoration.

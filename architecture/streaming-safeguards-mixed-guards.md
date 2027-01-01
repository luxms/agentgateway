# Mixed built-in response guards in streamed Chat Completions

> [!IMPORTANT]
> SG-25 implements ordered Mask, Reject and Audit guards in the admitted Chat/messages capability; validation evidence is recorded in the [implementation plan](streaming-safeguards-implementation.md). The existing pure Mask and pure Reject capabilities remain supported. `streaming: Buffered` remains explicit, with no automatic fallback.

## Semantic reference and admitted scope

The complete response loop in [`policy/mod.rs`](../crates/agentgateway/src/llm/policy/mod.rs) evaluates guards in configured order against the preceding guards' transformed response. It records every visited guard and stops at the first configured guard that rejects. Within a Regex guard, Mask rules transform sequentially; Reject and Audit rules report a positive outcome when any rule matches. Audit never changes text or blocks subsequent guards.

The admitted capability is nonempty messages-scope Regex guards using the five reviewed built-ins: SSN, Canadian SIN, credit card, email and phone. Include singleton and pure Audit policies as well as mixed-action sequences. Preserve existing singleton, pure Mask and pure Reject fast paths. Custom regex, remote guards, tool scopes and additional native protocols remain outside this increment.

A policy containing any Mask retains the current content/refusal capability and rejects unsupported nonempty reasoning. A policy containing only Reject/Audit can use the existing four simple text fields: content, refusal, reasoning and reasoning_content. This distinction belongs to the effective operation capability; do not infer it from whichever stage happens to run first. Tools and arbitrary metadata remain outside messages inspection.

For example, Email Mask followed by Email Reject permits `<EMAIL_ADDRESS>`; the reverse order rejects. Audit Email followed by Mask Email reports Audit then Mask. A later mask cannot sanitize the input already examined by an earlier guard.

## One tagged chain, three stage actions

Extend the existing pipeline in [`streaming_mask_pipeline.rs`](../crates/agentgateway/src/llm/policy/streaming_mask_pipeline.rs), rather than adding body wrappers or recognizers. A compiled descriptor carries each stage's concrete detector, original guard index and closed action: Mask, Reject or Audit. It also carries original guard actions and whether the operation can mutate text. Raw Mask order and duplicates remain significant; retaining raw probe rules is a simple correct first representation.

Mask stages retain their existing scanner, original owner, source-edit and projection behavior. Reject/Audit stages are read-only probes over the text arriving at that stage. Use the existing detector's Reject operation to establish a positive finding; forward unchanged pieces only through its committed frontier before a finding. A field barrier remains ownership bookkeeping, not a delimiter or EOF.

After a finalized Audit finding, that configured guard's outcome cannot change. Its probe stages become identity stages in every channel: retire their scanner contexts and forward owned text unchanged through the existing transfer machinery. This is justified by the positive result, not by assuming that uninspected bytes are safe. Later guards still inspect the forwarded view. Keeping dead Audit scanners alive could otherwise produce artificial resource failures that complete evaluation would avoid.

A Reject finding must reach the central ledger before any further projection or client release. Finish consumed-input/pending bookkeeping before reporting it. Do not leave a field cursor pointing at consumed bytes or reuse a pending scanner after deactivation.

The existing one-effect-per-step seam can carry a guard hit or a committed Mask projection witness. Audit/Reject hits need no source-span projection; Mask continues to track the earliest original-event witness for partial output evidence. Consume the effect before another semantic step. No per-field-by-guard bitmap is required.

## Decision ledger and the future-input dependency

Maintain one operation-wide ledger in [`streaming_committed_chat.rs`](../crates/agentgateway/src/llm/policy/streaming_committed_chat.rs): each guard's positive evidence, Mask preparation witness, the earliest candidate Reject index, and bounded cleanup progress. Full raw guard order remains available for rendering and telemetry.

When guard `j` finds a rejection, immediately suppress further client output. The finding proves that some rejection will occur, but its configured precedence and preceding outcomes may remain unresolved:

- An earlier Reject guard without a finding can still win on a future field or choice.
- An earlier Mask guard without a finding can still change from Allow to Mask.
- An earlier Audit guard without a finding can still change from Allow to Audit.

A final rejection may be emitted early only when the selected guard is known and **every earlier guard's outcome is final**. A positive Mask or Audit outcome is final; a negative outcome requires valid completion of the whole protected operation, including terminal framing/EOF. Therefore index-zero rejection is immediately decisive. A later rejection can also settle early when all preceding guards already have positive Mask/Audit outcomes and there is no unresolved earlier Reject.

Otherwise continue the earlier transformed paths until those dependencies settle or valid EOF establishes negative outcomes. A newly discovered earlier rejection lowers the candidate index and shortens the necessary prefix. Never use first-observed rejection or publish a provisional later Reject to avoid this dependency.

On final rejection at `j`, publish exactly guards `0..=j` in configured order, then render `j` using the existing rejection configuration and original evaluation context. Guards after `j` have no ordinary result or metric. On valid success, publish every guard's positive action or Allow. The existing post-header streamed rejection cannot change HTTP status retrospectively; explicit Buffered retains pre-header rejection behavior.

## Bounded suppression and pruning

A candidate rejection changes the output destination to a discard sink. Continue only stages strictly before that candidate; Mask stages in that prefix remain necessary to supply the exact transformed view to earlier unresolved guards. Do not discard an earlier transform merely because its own Mask outcome is already known.

Use the existing bounded cleanup/scheduling seam:

1. Install the new cutoff before further source admission or projection. Disable normal event release and waiter resolution immediately.
2. Reconcile channels in bounded steps. Remove a dead tail stage or one final field-output entry per step, accounting scanner text, pending workspace, queued pieces, edits and records as ownership retires. The same controller converts globally positive Audit stages to identity stages.
3. If a removed or bypassed stage owns pending Card/Phone work, drop that pending operation before indexing or resuming its stage. Preserve surviving pending work and its original reservation. Do not start another scanner during cleanup.
4. After reconciliation, resume the current active field at its saved original offset. No already-fed input is replayed. New channels inherit the current cutoff and Audit-positive state.

The pipeline's discard mode must stop looking up original event witnesses. Original owner endpoints remain on intermediate pieces and barriers, so the final-output map can be retired independently without breaking preceding transformations. New fields need only the current input owner endpoint, not final-output records. The last surviving stage consumes text and barriers directly into the discard sink, releasing bytes/counts instead of constructing output strings. A zero-stage prefix is an immediate decisive termination case; it must not index stage zero.

The inspector retains the one active parsed event needed to finish current source processing. It stops allocating new replay `MaskEvent` data and waiters while suppressed, retires old retained JSON/field associations, and discards consumed wire through the existing checked-offset body path. Retiring replay metadata must not drop the active parsed value prematurely or call normal `release_field` on output maps already owned by pipeline cleanup. No second transport, complete-response buffer or detached task is introduced.

The central ledger drives both cutoff and Audit-positive reconciliation. Pass shared status into cleanup rather than copying a guard bitmap into every channel. Do not scan all channels on each emitted byte. Existing bounded channel/stage/fragment metadata limits constrain reconciliation work, and each step returns through the common cooperative scheduler.

Audit bypass can make an older channel's queued text actionable even though the current active event names another channel. The same cleanup controller therefore has a second, drain phase after all channels are reconciled. It selects one channel and runs one existing pipeline step per inspector step, retaining that selection while work is actionable. Actual Phone rows still yield. Preserve the active event's input cursor and pending/finish continuation; when maintenance ends, the normal continuation observes completed work without feeding the input twice. A newly discovered probe hit restarts reconciliation. Never start a maintenance scanner beside a surviving pending workspace. The control-transition invariant is that a probe hit deactivates its own pending scanner before reporting its effect, and probes cannot begin while another scanner is pending; this requires direct source and cancellation tests.

## Abort telemetry is explicitly different from settled outcomes

On cancellation or inspection/upstream failure before a final decision, emit only:

- finalized positive Audit findings, and
- Mask findings with successfully prepared original-event witnesses,

strictly before the first configured Reject guard. Emit these known entries in configured order. Do not invent Allows or provisional Rejects. A Mask after an unresolved earlier Reject is speculative as an ordinary complete-evaluation outcome, even if its physical output had already been prepared; omit that ordinary result on abort.

For example, cancelling Reject SSN → Mask Email after an Email marker was prepared produces no ordinary guard result. Cancelling Audit SSN → Mask Email can retain the factual prepared Email Mask. Cancelling after a finalized Audit Email finding can retain Audit: it observes a stable preceding transformed view and does not require network-output preparation. An unknown earlier Audit cannot make a later guard unreachable.

This is the declared partial-result contract for the new mixed/Audit path. It does not change SG-24's pure Mask publication or existing singleton behavior. Flush once before retained upstream/usage/access-log owners finalize, including external body destruction. Use the same prepared-wire watermark and drop-order regression seams as SG-24.

> [!NOTE]
> Existing built-in telemetry identifies guard kind, phase and action, but has no configured guard index or partial-result flag. Consumers cannot reconstruct omitted positions or completion from a sparse entry alone. Physical downstream masks omitted because of speculative reachability would require a separate diagnostic schema; this increment does not relabel them as settled guard results.

## Resource and scheduling invariants

All stages/channels share the existing logical source/transformed-byte budget and fragment/edit limits. Raw stage duplicates and the central guard ledger require checked metadata admission before allocation. Original JSON and raw/prepared wire remain separately bounded. Do not multiply the operation budget by the number of guards.

There remains at most one pending Card drain or Phone workspace across the operation. Card retains its context/tail reservation; Phone yields after each actual dynamic-programming row, including finish and EOF. A positive Audit may free a pending workspace during reconciliation, while an earlier live stage must retain its state. Cleanup, effect consumption and active-field continuation must not bypass these ownership rules.

Once output is suppressed, dead wire, replay JSON, final output and later detector candidates must stop accumulating. Earlier genuine unresolved candidates can still exhaust their explicit limits. An endless provider may leave negative outcomes unresolved; existing timeouts and cancellation apply, but no unconditional overall deadline is implied and no hidden Buffered fallback is permitted.

## Implementation and acceptance gates

1. Compile the closed action-tagged capability and central decision ledger, preserving runtime comparison against the complete effective guard sequence. Preserve current fast paths; include Audit explicitly.
2. Extend the existing stage execution/identity projection, effect reporting and discard sink together. Land no unused generic pipeline abstraction.
3. Implement bounded global reconciliation, active-event continuation and one pending workspace. Check real state/byte/count retirement after candidate rejection and Audit bypass.
4. Enable the runtime/UI capability only after source, body, HTTP and inheritance/admission gates pass. Record actual validation evidence separately from this proposal.

Required fixtures include:

- The actual complete evaluator over Buffered-collected input as oracle for final text, configured winning rejection, visited per-guard actions and metrics. Exercise all five built-ins across Mask, Reject and Audit, rule duplicates and at least three-guard sequences.
- Mask removing a later match; reversing guards restoring rejection; Audit before/after Mask seeing the appropriate view; guards with several rules; singleton/pure Audit.
- Later Reject before an earlier future Reject, before an earlier future Mask/Audit hit, and before clean completion establishing earlier Allow. Verify no premature log or rejection; verify early cancellation of upstream once every preceding outcome is already final.
- Interleaved choices and independent semantic/HTTP cuts. Reasoning accepted for probe-only sequences but rejected by the explicitly narrower capability containing Mask; unrelated protocols retain their admission contract.
- Abort examples above, both before and after prepared witnesses; positive Audit with no prepared output; actual Card/Phone pending cancellation; inner/outer logging owners see the final sparse ledger exactly once.
- Streams far longer than the wire/output budget after a provisional reject; bounded dead-stage/output retirement; globally positive Audit freeing other channels' old tails; candidate index lowering during drain; active field/finish continuation after pending-stage removal.
- Long open Email/Card components through later probes, exact Phone row yielding, terminal choice/DONE/EOF distinctions, trailers, malformed tail, resource errors and valid empty completion. Errors must not replay held originals or fabricate a settled visited prefix.

> [!NOTE]
> Completing this built-in messages slice still leaves custom/contextual regex, remote mutation, reasoning mutation, tool JSON, copied terminal snapshots, other native protocols and reversible-token integration as separate capability work.

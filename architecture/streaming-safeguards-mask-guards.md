# Multiple built-in Mask guards in streamed Chat Completions

> [!IMPORTANT]
> SG-24 is implemented, independently reviewed and locally validated; see the [recorded results](streaming-safeguards-implementation.md#sg-24-local-validation--2026-12-31). It extends the existing ordered-mask pipeline to separate pure Mask guards; mixed actions remain subsequent work. YAML `streaming: Buffered` stays an explicit choice, with no automatic fallback.

## Scope and reference behavior

The admitted shape is multiple nonempty messages-scope Regex response guards, each using only built-in Mask rules. SSN, Canadian SIN, credit card, email and phone retain their existing detector semantics. Content and refusal remain separate channels for each Chat Completions choice. Nonempty reasoning, tool mutation, custom regex, remote guards and other native response formats are not enabled by this step.

The reference is the complete-response guard loop in [`policy/mod.rs`](../crates/agentgateway/src/llm/policy/mod.rs): each guard mutates the previous guard's output and records a separate outcome. Raw rule order and duplicates matter within and across guards. For example, separate SSN Mask and Email Mask guards applied to `123456789@example.com` produce a different result when reversed. A canonical detector union cannot represent this operation.

Flattening these pure Mask rules into one existing semantic chain preserves transformed text. Retaining the originating guard on each stage preserves separate outcomes. The existing singleton, one-guard ordered Mask and multiple Reject paths keep their execution and publication contracts.

## Small shared runtime seam

The compiled capability carries an ordered array of `VerifiedMaskStage { detector, guard }` and the original guard count. Runtime admission must compare this full sequence with the effective configuration. Guard indexes refer to configured order; duplicate guards remain separate positions.

[`streaming_mask_pipeline.rs`](../crates/agentgateway/src/llm/policy/streaming_mask_pipeline.rs) supplies the same stage-local scanners, projector, original field owners and field barriers as [SG-22](streaming-safeguards-ordered-masks.md). Each stage additionally knows its original guard index. The original field record stores its event ordinal alongside the existing owner endpoint. Intermediate pieces retain that owner; no per-piece guard history or per-field-by-guard bitmap is required.

After a semantic step, a small transient effect slot reports either a guard's recognized mutation or a successfully committed projection's earliest affected original event. The inspection layer consumes that slot before another step can overwrite it. A projection effect also proves a semantic hit for its guard. Projection preflight alone cannot publish an effect: ownership transfer must have committed successfully.

[`streaming_committed_chat.rs`](../crates/agentgateway/src/llm/policy/streaming_committed_chat.rs) keeps one O(guards) ledger: semantic-hit state and the minimum original-event witness per guard. The minimum must be updated for every effect, not merely the first discovered effect. Interleaved choices can reveal a later-wire effect before a stalled earlier field's effect.

The existing consecutive-event release establishes a prepared-event watermark. Advance it only after [`streaming_guardrails.rs`](../crates/agentgateway/src/llm/policy/streaming_guardrails.rs) successfully validates and builds the prepared wire release. An inspection-ready event, failed serialization or failed wire-offset validation does not establish prepared output. No second body wrapper, transport scheduler or detector algorithm is introduced.

## Complete and partial outcomes

On valid semantic completion and successful terminal framing/release preparation, emit one outcome per guard in configured order: Mask for a semantic hit, otherwise Allow. A valid empty response therefore emits Allows for this new path. Do not change existing singleton empty-response behavior incidentally.

On error, cancellation or external body drop, emit only factual partial Mask outcomes whose original-event witness is at or before the successful prepared watermark. Emit those entries in configured order, omitting unknown outcomes. An earlier guard without a known hit does not justify hiding a later guard's already-prepared mask: in a pure Mask chain no earlier Reject can make the later guard unreachable. Conversely, recognized or projected mutations still held behind another field are insufficient evidence of prepared output.

Prepared means committed to the body's release queue, not acknowledged by the peer. This matches the existing streaming distinction between prepared sanitizer output and delivered network bytes. Partial records must not be described as complete-response Allows or complete evaluation results.

> [!NOTE]
> The existing telemetry schema records guard kind (`regex`), phase and action, but these built-in entries have no configured guard index or partial-result flag. Sparse abort entries preserve the order of known outcomes; consumers cannot reconstruct omitted guard positions or identify completion from an entry alone. SG-24 does not extend that schema.

Keep semantic hits separate from final-wire equality. Current built-in marker text survives subsequent built-in masking, but an intermediate mutation can remain held or be discarded on error. Future custom transformations could undo earlier text changes while each complete evaluator still records Mask. Those future transformations require their own capability proof.

## Ownership and terminal ordering

The new path flushes its ledger once at operation termination. Explicit terminal handling must flush before dropping the retained upstream body or usage logger. External cancellation requires the same guarantee: a `PinnedDrop` hook on the existing guarded body flushes before its fields are destroyed. A destructor on a later-declared inspection field alone would run too late.

The outer HTTP body's representation currently precedes its lifecycle observers in [`crates/http/src/body.rs`](../crates/http/src/body.rs), so dropping the guarded representation runs this hook before the outer access-log observer finalizes. Protect that integration with a drop-time observer test. Querying the log only after every owner has disappeared would not prove correct finalization order.

A recorded flag makes explicit terminal cleanup and subsequent destruction idempotent. Error/drop cannot append duplicate logs or trip counts. Unknown guards produce neither Allow entries nor invented successful metrics. Existing singleton and Reject publication remain unchanged.

## Resources and progress

The existing shared text, fragment, edit, original JSON and raw/prepared-wire limits remain in force. Flattened stages do not receive independent copies of the operation budget. Raw duplicate stages consume real metadata, and the additional central guard ledger has a checked O(guards) admission charge before allocation, including empty streams. The nominal charge is `96 * guard_count + channel_count * (96 * raw_stage_count) <= response_buffer_limit`; minimum capacity for the ledger plus one channel is checked even when the response contains no text. These are logical metadata allowances, not RSS measurements. Use checked arithmetic; do not infer the raw stage count from a deduplicated detector set.

The only additional field metadata is its original event identity. Evidence updates are constant time per effect. Terminal publication is bounded by the admitted guard count, not the number of fields or stream duration. Retired field records must remain available until projection has resolved any owner needed by the current evidence transaction.

Card retains the existing pending-context/tail reservation. Phone retains the single derived workspace and yields after each actual dynamic-programming row. Field barriers do not become lexical delimiters or EOF, and generated markers remain ordinary input to downstream detectors. Long open Email and Card components must still make incremental progress. Cancellation drops the same single pending operation and upstream owner.

## Required acceptance evidence

- Compare all 25 ordered detector pairs, split across separate guards, with the actual complete guard evaluator over Buffered-collected content. Check final text and each ordered outcome, including duplicate guards, duplicate rules and longer chains.
- Exercise Allow/Mask, Mask/Allow and multiple Mask outcomes discovered in an order different from configured guards. Include valid empty completion.
- Check semantic delta cuts separately from HTTP byte partitions, choice/refusal isolation, long open components, field barriers and unchanged ordinary metadata.
- Distinguish a recognized hit, committed stage projection and successfully prepared original event. Unrelated safe output must not make a held mutation publishable.
- Use interleaved choices where a later-discovered effect belongs to an earlier original event. Verify that the minimum witness, rather than first discovery, controls partial publication.
- Cancel or fail before and after prepared witnesses. Verify sparse configured-order Mask entries, no unknown Allows, no duplicate metrics and no held originals released.
- Capture logs inside actual upstream/outer observer destruction to prove flush ordering. Include Phone/Card pending cancellation and terminal error cleanup.
- Exercise raw guard/stage metadata limits before allocation, shared byte/count accounting, retained output release, terminal framing, effective-policy consistency and actual client-format admission.

> [!NOTE]
> This slice does not complete multiple-guard composition. Mixed Mask/Reject/Audit chains must preserve the selected rejection's visited guard prefix; they cannot reuse pure-Mask partial publication without resolving speculative reachability. Reasoning mutation, custom/remote guards, tool JSON, additional protocols and reversible-token integration remain separate work.

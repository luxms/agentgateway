# Multiple response guards: ordered decisions and streamed output

> [!IMPORTANT]
> SG-23 implements and locally validates the first slice: multiple built-in Reject guards on streamed Chat Completions, with [evidence in the implementation plan](streaming-safeguards-implementation.md#sg-23-local-validation--2026-12-31). Separate pure Mask guards are specified in the [SG-24 contract](streaming-safeguards-mask-guards.md); mixed Mask/Reject/Audit sequences remain subsequent work. This does not change the wider safeguards goal or silently select `streaming: Buffered`.

## Existing behavior is the reference

[`Policy::apply_response_prompt_guard`](../crates/agentgateway/src/llm/policy/mod.rs) runs the configured response guards in order. Each guard visits the whole response, applies its mutation, records its own result, and then permits the next guard to run. The first configured guard that rejects stops the loop. Guards after it have no result or metric. Separate Regex guards produce separate log entries even though their `guard` names are identical.

`evaluate_regex_response` aggregates a guard's result across its selected text fields. `apply_prompt_guard_regex_with_limit` applies Mask rules sequentially to transformed text; Reject and Audit do not mutate. `apply_single_response_guard` renders the selected guard's rejection with its configured details and evaluation context. CEL `guardrails[0]` is the synthetic rejecting-guard entry used by the existing renderer, not an accumulated history to substitute into that expression. Preserve the original request/LLM context and existing render/error classification.

The observable reference is therefore more than the final sanitized string: it includes the selected rejection, its body/status/header configuration, ordered per-guard outcomes, and the absence of results for skipped guards. Streaming still uses the existing post-header rejection representation; it cannot retrospectively change a committed HTTP status. Exact ordinary HTTP rejection status remains a property of the explicitly selected pre-header Buffered path.

## The unavoidable future-input dependency

Consider two Reject guards:

1. SSN, with rejection body `first`.
2. Email, with rejection body `second`.

A provider emits an email now and an SSN in a later delta or another choice. Complete evaluation chooses `first`. Returning `second` at the first observed Email match changes policy precedence. Independent body wrappers, source-order winner selection, or an OR of detectors that forgets guard ownership cannot preserve the reference.

An earlier Reject guard with no finding remains unresolved until every protected channel has genuinely completed. Finishing one choice or one event does not prove that another choice or later field contains no match. A later settled finding proves that output will ultimately be rejected; it does not necessarily determine which configured rejection wins.

This dependency also affects telemetry. Publishing a speculative later Reject entry, then replacing it after an earlier finding, reports a guard that complete evaluation might never visit. There must be no speculative trip counter or public guard log for those later results.

## First runtime slice: multiple built-in Reject guards

### Admission and representation

Keep the existing singleton/SG-22 capability intact. Add a private compiled sequence carrying the raw ordered guard membership and one canonical detector union, for example:

```text
VerifiedBuiltinRejectGuards {
    guards: Arc<[StreamingBuiltins]>,
    detectors: StreamingBuiltins,
}
```

Each guard must be a nonempty messages-scope Regex Reject guard containing only the five reviewed built-ins. Duplicates inside a guard can be deduplicated because these rules do not mutate or select different rejection bodies. Guard order and duplicate guards remain significant: they have distinct positions and outcomes. The request-specific plan and runtime must compare the full ordered capability against the effective guard configuration.

Pure Reject channels retain the current content, refusal, reasoning and reasoning_content identities. No new native protocol, tool scope, custom regex or remote evaluator is enabled. YAML `streaming: Enabled` selects the verified path only for the admitted effective policy and streamed client Chat Completions operation. Unsupported combinations retain their disclosed existing treatment; there is no blanket block on unrelated API operations.

### Shared recognition and the decision ledger

The response needs at most five concrete detector states per channel, not one copy per guard. All Reject guards inspect the same unmodified text. A detector finding maps to the earliest configured guard containing that detector.

Keep an earliest candidate rejection index. Initially all selected detectors are necessary. A finding lowers the candidate index; thereafter only detectors used by guards strictly before that candidate need further inspection. Index zero is immediately decisive. Otherwise continue until an earlier finding lowers it again or valid semantic completion proves that all earlier guards allowed the response. Negative settlement uses the existing protocol-completion and framing/EOF validation gate; merely observing one finish event or DONE is not a substitute for that successful gate.

This first slice needs only bounded matched/needed detector bits and a candidate index, not a generic policy interpreter. It should nevertheless expose an explicit distinction between `Continue`, a provisional rejection that suppresses output, and a final selected rejection. The existing `Advance::WorkYield` contract remains independent: each actual Phone row still yields.

Finding bookkeeping must complete before control returns to the body. In particular, do not leave an active field/member cursor pointing at text already consumed, or keep a matched Phone workspace alive merely because earlier guards must continue. Stable canonical detector slots avoid shifting pending member indexes. Retire unnecessary detector tails across channels in bounded cleanup steps before accepting more source; dead state must not cause artificial shared-budget exhaustion. Preserve the observed source positions needed by existing field/terminal bookkeeping.

### Suppress output, continue bounded inspection

Before a finding, release only the normal consecutive prefix certified by every needed detector. Once any rejection is certain but its precedence is unresolved:

- Suppress further client content immediately. A later decision must not replay held originals.
- Discard output-only wire/event bookkeeping as it becomes unnecessary. Continue parsing the actual provider stream and feeding only the earlier guards that can still affect the decision.
- Keep genuine detector candidates, the current bounded parsed event and required protocol identity/completion state. Do not accumulate the complete response for replay.
- Continue the same upstream body, decoder and cooperative scheduler. No detached task, second transport or hidden Buffered collection is introduced.
- Once precedence settles, emit the selected guard's existing streamed rejection and cancel/drop the upstream owner through the common terminal path. Discard trailers and later data as for an existing terminal rejection.

This requires a narrow suppress-and-drain state in [`streaming_guardrails.rs`](../crates/agentgateway/src/llm/policy/streaming_guardrails.rs) and decision bookkeeping in [`streaming_committed_chat.rs`](../crates/agentgateway/src/llm/policy/streaming_committed_chat.rs). Quarantine means no further output, not an unbounded retained queue. Avoid constructing dead ready-event/owner records just to discard them after their previous limits have already been exceeded.

The provider may need to finish before a later rejection can be selected. Existing request/backend timeouts and client cancellation still apply; the implementation must not invent a default deadline or claim that optional idle/request timeouts supply an unconditional total deadline. An endless provider can leave earlier negative outcomes unresolved. Document that latency consequence rather than returning a lower-priority rejection.

### Outcomes and failure boundaries

On final rejection at index `j`, record exactly the visited prefix: Allow for guards `0..j`, excluding `j`, then Reject for `j`. On complete success record Allow for every configured guard. Preserve separate entries and trip counts for duplicate guard positions. A valid empty response follows the complete evaluator's empty-input outcome; malformed input or cancellation must not be mistaken for successfully evaluated emptiness. Existing singleton behavior need not be broadened incidentally.

A provisional later finding is internal evidence only. Cancellation or a parser/resource/upstream error before precedence settles produces the existing terminal inspection/cancellation behavior, not an invented final Reject or Allow outcome. A pending detector target is not itself an owned Phone workspace; retain the actual workspace accounting and row checks.

The equivalence claim is for admitted, valid completed semantic responses. As with the existing streaming path, an already decisive early rejection can stop reading before an invalid future tail arrives. Do not claim that unread transport errors have the same precedence as collecting the entire response first.

## Subsequent slices toward full composition

### Separate Mask guards

For compatible messages-scope built-in Mask guards, final text can use the SG-22 stage chain with guard boundaries retained. Flattening their ordered rules is valid for text, but discarding those boundaries is not valid for telemetry. Each stage must identify its originating guard, and the operation must aggregate Mask/Allow evidence separately for each guard across all fields.

An earlier guard with no current match may still become Mask later. For the new pure all-Mask path, retain semantic-hit and prepared-output evidence per guard, then flush once in configured order at operation termination. On valid success, publish every guard's Mask/Allow. On error or cancellation, publish only guards with factual prepared Mask output, omitting unknown outcomes rather than inventing Allows. Requiring a settled configured prefix would unnecessarily hide an already-applied later mask: pure Mask guards have no earlier Reject that could make them unreachable. Existing singleton publication timing remains unchanged.

Retain the earliest original event ordinal among each guard's effects, not the first effect discovered by the scheduler. Interleaved choices can discover a later-wire effect before an earlier stalled field's effect. A successfully prepared consecutive-prefix watermark can then establish visibility with O(guards) metadata, rather than a per-field-by-guard bitmap. Keep semantic hits separate from prepared effects: an intermediate change may remain held or be lost on cancellation. Current built-in markers survive subsequent built-in masking, but future custom/remote transformations must not infer complete per-guard outcomes from final-text equality. Explicitly flush the ledger before the upstream owner/logger finalizes; do not rely on incidental struct field-drop order.

These publication rules need dedicated tests before enabling the slice. They must not be reused blindly for mixed chains: an earlier Reject can make a later speculative Mask unreachable in complete evaluation. Mixed final outcomes must obey the selected rejection's visited prefix; any separately exposed physical transformation evidence would need its own clearly distinguished semantics.

Mask continues to support content/refusal only. Field owners and barriers remain exactly the SG-22 mechanism; boundaries between guards are not lexical delimiters or semantic EOF. Raw rule order and duplicates remain preserved within and across guards. Source, transformed pieces, original JSON, stage metadata and fragment/edit limits remain shared, not multiplied independently per guard.

### Mixed Mask, Reject and Audit guards

An earlier Mask changes the input of a later Reject or Audit. For example, Email Mask followed by Email Reject permits the transformed marker; Email Reject followed by Email Mask rejects. Original-source detector sharing is valid only between non-mutating guards receiving the same transformed view. A later mask must never sanitize a value retroactively for an earlier Reject guard.

Extend the existing semantic stages with guard-indexed read-only detector probes at the relevant transformed boundary. Mask stages retain their existing projector. Do not stack bodies or create a second complete detector implementation. After a provisional rejection at `j`, stop executing guards after `j`, discard dead client output, and continue only the earlier transformed paths needed to settle precedence and their ordered outcomes.

Audit has a match/no-match outcome but neither mutation nor blocking. Its positive outcome can settle early; absence needs completion. Likewise, an earlier Mask with no known match may still affect its final log action later. Thus even when the selected rejection body cannot change, exact earlier outcome reporting can require additional input. Do not silently switch to first-observed telemetry or publish speculative later guard entries to avoid this dependency.

This mixed slice must explicitly resolve per-guard field capabilities. Pure Reject/Audit inspection can include the reviewed reasoning text channels; any Mask path still lacks reasoning mutation support. Signed content, tool JSON, remote mutations and additional protocol snapshots remain separate capability work. Native unsupported fields must not be mislabeled as detector findings. Preserve unrelated routes and the existing explicit Buffered choice.

## Acceptance sequence

1. **Reference-only tests:** exercise the actual complete evaluator and Buffered replay before runtime expansion. Include guard-order versus text/choice arrival order, per-guard logs, first-rejection body/status/headers, synthetic CEL rejecting context, Mask suppressing later Reject, Audit continuation, empty success and short-circuiting later guards.
2. **Pure Reject runtime:** all five detectors and representative guard permutations/duplicates; early later finding followed by earlier finding in a late delta/choice; the same early finding followed by earlier clean completion; first guard finding cancels promptly. Check exact visited outcome prefix, not merely whether any rejection occurred.
3. **Bounded precedence drain:** stream far beyond the wire/output budget after a provisional rejection while earlier detectors remain necessary. Assert no client content or DONE leaks, discarded output does not accumulate, shared candidates remain bounded, Phone rows yield, and unneeded detector state retires. Test malformed input, deadline/upstream errors and cancellation while the decision is provisional.
4. **Cross-boundary invariants:** independent semantic delta cuts and HTTP partitions, complete-oracle decision equality, choice/field isolation, actual completion requirements, safe prefix before rejection and no released sensitive-match prefix. Include valid empty semantic completion and no false success on malformed/metadata-only termination.
5. **Separate Mask guards:** all ordered detector pairs split across guard boundaries, duplicates, three guards and cross-field outcome order, compared with the complete evaluator. Reuse long open-component, resource, cancellation and field-owner cases from SG-22.
6. **Mixed/Audit integration:** transformations that create/remove later matches, earlier late rejection overriding a later candidate, speculative downstream results discarded after an earlier winner, ordered per-guard outcomes, scope admission and resource retirement after pruning later stages.
7. **Runtime admission and UI:** effective-policy merge, full compiled-plan consistency, actual client format and persisted guard order agree. New capabilities ship only with their source/body/HTTP and relevant UI gates; full regressions and independent review remain required.

> [!NOTE]
> Completing the pure Reject slice does not complete multiple-guard composition. Separate pure Mask guards are covered by [SG-24](streaming-safeguards-mask-guards.md). Mixed Mask/Reject/Audit precedence, reasoning mutation, custom and remote guards, tools, additional native protocols and integration with the separate reversible-token feature remain tracked work. Findings about transport correctness do not change detector accuracy or certify arbitrary regular expressions.

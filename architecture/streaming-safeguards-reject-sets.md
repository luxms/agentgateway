# Composing built-in Reject rules in one streamed guard

> [!IMPORTANT]
> This increment is implemented and locally validated as SG-19; final evidence is recorded in the implementation plan. It extends one messages-scope Regex guard under the YAML setting `streaming: Enabled` to any nonempty set of the five reviewed built-in detectors. SG-19 itself does not compose ordered masks or multiple guards; SG-22 adds ordered masks, and [SG-23](streaming-safeguards-multiple-guards.md) adds pure built-in Reject guard sequences with distinct configured outcomes. Buffered remains explicit.

## Semantics and admission

A single Reject guard returns the same configured rejection body when any of its rules finds a match. No replacement is made between rules. The gateway can therefore evaluate each selected detector against the same original text and stop at the first settled finding without changing this guard's result. Detection accuracy remains that of the existing complete recognizers.

The internal capability stores a closed, canonical set of SSN, Canadian SIN, credit-card, email and phone detectors. Duplicate Reject rules do not allocate or execute duplicate scanners. The original guard still supplies the rejection/CEL response and one recorded guard outcome. Empty rules, custom regexes, Audit and multiple response guards do not select this capability. Mask has a separate [ordered sequence capability](streaming-safeguards-ordered-masks.md) in SG-22; its raw rule order and duplicates are never collapsed into this Reject set.

The client operation is streamed Chat Completions. Content, refusal, reasoning and reasoning_content are separate channels for each choice. Native Responses, Anthropic, Gemini and Realtime retain their existing paths and are not certified by this capability. Tool payloads and vendor metadata remain outside messages scope.

## Shared release and scheduling

Each channel owns at most five existing recognizer states. Source is read from the one parsed event; no extra body, SSE decoder, copied event or detector algorithm is introduced. A channel's release frontier is the minimum commitment of its selected detectors. The existing event queue releases only a consecutive ready prefix, preserving head-of-line ordering across fields and choices.

Members advance in synchronized bounded rounds over the same UTF-8-aligned source interval. A later round cannot start until all members have consumed the current interval and any pending Card scan or Phone evaluation is drained. The canonical internal order is Email, SSN, SIN, credit card, Phone. Email goes first so a resolving scalar can free an at-cap candidate; Phone goes last and retains the existing single pending evaluator and one actual DP row per body poll. This order is not a user-configurable rule order for mutation.

Choice finish, DONE and EOF use the same bounded member operations. Card batches and Phone rows remain resumable during terminal draining. Completion continues from the next detector index only after the current owned operation has drained; it cannot mark the entire channel finished after Card while Phone remains unchecked. Reject or inspection failure terminates the operation; held originals cannot be replayed afterward. Cancelling a pending operation drops its upstream owner without inventing a successful guard outcome.

## Aggregate resource accounting and chunk grouping

For a composite with more than one detector, let `B` be the existing operation source/working budget, `S` the total retained source across all channels and detectors, `N` the number of selected detectors, and `R` the largest current finite-detector retained context in the active channel. A fast round of `q` source bytes is admitted only when:

```
S + N*q + 2*(R + q) <= B
```

Each detector's retained source grows by at most the number of bytes consumed. The additional term reserves the finite scanner's context and possible tail copies. The bound covers every intermediate scalar in the round, so batching cannot skip a source-budget failure that scalar processing would encounter. The round is also limited by the existing detector/candidate scan quanta and UTF-8 boundaries. A credit-card quota with no proven bulk quantum forces scalar processing.

If no complete scalar fits this conservative bulk allowance, the engine processes exactly the next UTF-8 scalar in canonical order under actual per-member budgets. It does not retry a mutated scanner, truncate source, increase `B` for every rule or silently switch to Buffered. Genuine one-scalar exhaustion terminates inspection. Finite temporary-context checks apply both to append and finish; otherwise a fixed recognizer's terminal allocation could escape the shared budget while another channel retains text.

A pending Card context replaces its old retained tail and is charged once in aggregate source. Its initial context/replacement reservation remains valid while other members wait. Resume reuses that context rather than copying it or recharging it against a newly reduced temporary allowance.

Composite channel metadata uses the existing nominal 96-byte charge per selected detector: `max(1, B / (96*N))` channels. Event/field/wire limits remain shared. Phone retains its separately derived single-evaluator workspace allowance. These are logical component budgets, excluding allocator capacity, parser internals and process RSS; cold phone initialization remains non-preemptible.

## Acceptance gates

- All 31 nonempty detector subsets against the complete original guard/Buffered oracle, with isolated positive fixtures and unchanged harmless wire.
- Rule permutations and duplicates preserve one verdict and do not multiply phone evaluator rows.
- Representative logical delta cuts, whole/event/bytewise transport and exhaustive two-way byte cuts; emitted text ends before the earliest complete-recognizer match of any selected detector.
- Shared small-buffer progress, real aggregate exhaustion, synchronized-round grouping and scalar fallback. Include one channel finishing while another holds source near the budget, plus a successful alternate completion order at the same budget.
- Actual body polling, phone rows through four fields and two choices at finish/DONE, errors, cancellation and truthful outcomes.
- HTTP cases for each detector with the guard's original CEL rejection, an unresolved email prefix beyond other detector horizons, and safe-prefix delivery while provider continuation is paused.
- Effective policy inheritance, client protocol selection, preserved singleton Mask behavior and UI configuration persistence.

The local repository default-member regression gate passed; see the [implementation evidence](streaming-safeguards-implementation.md#s4-increment--composed-built-in-reject-rules-sg-19). The broader composition task remains open: sequential Mask rules inspect earlier replacements, and separate guards have ordered rejection/logging precedence. Those semantics require a separate transformed-source and verdict design.

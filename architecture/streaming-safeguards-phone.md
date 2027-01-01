# Incremental phone detector: implementation and acceptance contract

> [!IMPORTANT]
> **Implemented and locally validated on the feature branch (SG-18).** The phone scanner, resumable scheduler, resource accounting and singleton admission pass the scanner, guarded-body and HTTP gates recorded in the implementation plan. GitHub CI and broader protocol coverage remain unverified. Earlier evaluator measurements below describe the preparatory source harness, not gateway HTTP performance. The implementation reuses the existing Chat transport/projector without changing phone accuracy. The [implementation plan](streaming-safeguards-implementation.md) records delivered capabilities and validation separately.

## Actual source semantics

`policy/recognizers/phone/mod.rs::recognize` uses:

```text
(?i)(^|[^0-9])([+()]?[0-9][0-9\t\p{Zs}().\-+]{6,255})
```

The much larger `_r` compiled in `PhoneRecognizer::new` is unused and is **not** the recognized language or a source for the streaming bound.

The full regex match includes a consumed leading non-digit scalar, unless the `^` alternative matches at the real start of input. Capture 2 is passed to the whole-candidate evaluator. Complete `captures_iter` advances to the **full match end**, even if the candidate yields no valid number. The leading capture must affect scanner position but must not be masked unless it belongs to a returned number's actual span.

`PhoneCandidateEvaluation` preserves the original `split_numbers` algorithm over the whole capture 2: it splits words using Unicode `\S+`, and chooses a dynamic-programming solution maximizing covered digits, then preferring fewer matches. Each proposed number spans at most six words and 32 **bytes**; candidates with more than 15 or fewer than seven ASCII digits are skipped. The parser checks US, GB, DE, IL, IN, CA and BR in that order and trims trailing non-ASCII-digit characters before returning a span. These decisions and tie behavior must remain unchanged.

**32 bytes is not a commitment/lookbehind bound.** Later words in the same candidate can change the DP solution for earlier words. Do not mask or reject an early apparent phone number until the candidate selected by the raw regex is immutable.

## Byte bounds

Quantifiers count characters, not bytes:

- Capture 2 has at most 257 scalars: optional ASCII prefix + one ASCII digit + 255 tail scalars.
- The full match adds at most one arbitrary non-digit scalar, which can take four UTF-8 bytes.
- In the locked `regex-syntax 0.8.12` table (`src/unicode_tables/general_category.rs::SPACE_SEPARATOR`), every `Space_Separator` is at/below U+3000. The current `regex-automata 0.4.19` dependency uses that table. The largest tail scalar is therefore three bytes. Actual current bounds are **767 bytes for capture 2** and **771 bytes for the full match**. A fixture reaching this raw bound is a four-byte non-digit prefix followed by `+1` and 255 U+3000 spaces; it need not be a valid phone number.
- A table-version-independent conservative full bound is **1026 bytes**: 4 + 1 + 1 + 255×4. Using that bound avoids silently becoming unsafe if a future Unicode table adds a supplementary-plane Zs character.

The implementation uses the conservative 1026-byte bound and retains the actual 771-byte case as an oracle fixture. This is a raw-regex bound, not an accepted-phone length. Reducing it to match the current Unicode table would require a separate dependency-sensitive proof.

## Preserve one raw cursor and share the candidate evaluator

Unlike email, phone has a finite raw candidate bound and one pattern. `recognizers/phone/stream.rs::PhoneCommitState` stores one original-byte raw cursor and one pending whole-candidate evaluation. It uses the existing regex rather than duplicating its consumed-prefix grammar.

Shared recognition and source coordinates:

1. The active candidate regex is now a shared module-level static. Its pattern text is unchanged.
2. `PhoneRecognizer::evaluate_candidate(run: regex::Match)` now drains the same `PhoneCandidateEvaluation::resume_row` method that a streaming caller can resume. The state borrows complete-response input or owns a candidate through `Cow<str>`, stores word byte ranges, and preserves the original score/choice arrays, reverse row order, regional checks, strict tie rule and final reconstruction. `finish` returns no result before all rows complete. Complete `recognize` retains its original sort/dedup. Do not add a second DP or regional parser for streams.
3. The scanner uses offset-aware `captures_at`, records capture 0's start/end separately from capture 2, and advances the saved raw cursor to capture 0's end before candidate evaluation. Invalid candidates still consume the cursor.
4. The owned streaming candidate is evaluated at local base zero. Its returned byte ranges are mapped to original source offsets with checked arithmetic, and must end within the consumed raw capture. Only returned phone spans become edits; capture 1 is merely scanner context.

Keep the real preceding scalar in the source context, but search at the saved raw cursor/context-search offset. Never reset search to a predecessor already consumed by a previous match. An unconsumed actual `>` may remain searchable after its privacy commitment; its cursor is preserved explicitly. Never let a compacted buffer's index zero become an artificial `^` start. Only the original stream's zero offset may use that branch.

## First conservative commitment proof

Use a source frontier S at a UTF-8 boundary at/before N−1026, or N at genuine completion. Finalize a raw match only when its **full match start < S**, or at completion. Then its entire possible raw body and the context needed to fix greedy selection are present. All earlier possible raw matches are also settled.

The raw cursor advances to each settled match’s full end before evaluation, even if the DP later returns no result. Commitment waits for every row and the complete result. After each candidate, it can advance to the smaller of S and that raw end; the scanner then handles later candidates. When no further settled candidate remains, it commits S and preserves any larger consumed-match cursor. This applies the card cursor principle to one capture-bearing regex; it does not make arbitrary regexes eligible.

A settled raw candidate's DP output is immutable. Reject can terminate on any returned number. Mask can queue the returned original spans and reuse the projector even if a span ends beyond S. Returned spans within a DP solution are nonoverlapping; future raw candidates cannot overlap the already consumed full candidate. Phone does not need email's indefinitely open-domain identity.

The delimiter increment adds one separately reviewed real boundary: `>`. Pending work records a raw-start cutoff and a monotone privacy endpoint. A candidate starting strictly before the delimiter has a final body; a raw match starting on that delimiter can capture a following run and remains provisional. Privacy may include `>` while raw search retains it. Width-derived settlement and genuine completion remain available. Other class-ending-character optimizations and maximum-tail-count shortcuts require their own proof; a temporary HTTP/SSE end is never a semantic boundary. See the [delimiter contract](streaming-safeguards-delimiters.md).

## Limits and cooperative work

The effective response buffer limit `B` bounds aggregate retained phone source bytes across channels. This includes the real predecessor kept after compaction. Each input step takes a UTF-8-aligned prefix of at most 4096 bytes and at most the remaining source capacity. Pending work drains before more source is admitted. A long source can therefore progress through several steps even when it arrives in one provider delta; source admission does not reserve an arbitrary half of `B` for evaluation.

The single active evaluator has a **separate derived logical workspace cap**, `pii::MAX_PHONE_WORK_BYTES`. Before making the owned candidate copy, `PhoneCandidateEvaluation::owned_charge` checks the candidate dimensions and accounts for candidate text, word ranges, score/choice slots, retained matched strings, transient regional best matches and result/range vectors. The upper dimensions come from the existing regex: at most 1022 candidate bytes, 257 scalars, 129 words and 130 score/choice slots. A tentative match stores at most 32 matched bytes plus the fixed entity label. Only one pending channel can own this workspace at a time.

Thus phone source plus evaluator retention is bounded logically by `B + MAX_PHONE_WORK_BYTES`, in addition to the existing event, metadata, mapping, raw-wire and output budgets. Workspace does not compete with unrelated future source bytes for `B`; otherwise identical text could fail merely because it arrived in a larger delta. The workspace limit is an internal derived constant, not a new configuration setting or a minimum allowed `B`. Very small source budgets can still exhaust before the conservative frontier advances. Retained edit capacity is checked independently; a completed candidate can yield several disjoint phone spans.

> [!IMPORTANT]
> These are logical component budgets, not process-RSS bounds. Allocator capacity, parser internals and library metadata are not included in the evaluator charge. Source allocation and workspace are released on terminal completion or operation cancellation. Phone state and the separately owned pending Card context are boxed, so their larger storage is not replicated in every detector state.

## Shared scheduler and terminal work

A whole phone candidate is too expensive to use as one scheduling unit in the measured fixtures below. The complete recognizer and streaming scanner use the same `PhoneCandidateEvaluation::resume_row`: one original reverse-word DP row, with at most six proposed spans and seven regional checks per span. Results become available only after every row completes; no alternatives or regions are dropped.

The existing Chat engine retains one pending channel and its target frontier. A resume performs at most one row, or a separate raw-scan/setup step. After an actual row, the private `Advance::WorkYield` result makes the shared body wake and return `Pending` immediately; its usual 32-step loop cannot multiply the number of rows in one poll. A finalized Reject may terminate immediately instead. Input for another field or channel waits until the pending work is drained. No second body or SSE parser is introduced.

The same path handles choice `finish_reason`, `[DONE]` and final transport draining. Choice completion visits field keys separately; terminal processing keeps a channel pending until all its raw candidates and DP rows finish. This matters because EOF may expose many candidates in the retained tail. The operation cannot complete or release affected source while that work remains. Successful terminal completion clears the retained source; cancellation drops the owned evaluator and upstream owner through the shared lifecycle.

> [!NOTE]
> One row is a cooperative work unit, not a wall-clock guarantee. Candidate setup, JSON parsing and serialization remain bounded synchronous work; the final-row step also counts and reconstructs the complete result. A row cannot preempt an individual regional parser call or cold library initialization. The historical cost measurements below keep these limits explicit; actual guarded-body tests additionally verify row counts per poll, including terminal draining and cancellation.

### Measured evaluator cost — 2026-12-31

The ignored `phone_candidate_evaluation_cost_probe` is reproducible from the source tree, for example:

```sh
cargo test --locked --profile quick-release -p agentgateway --lib \
  phone_candidate_evaluation_cost_probe -- --ignored --nocapture --test-threads=1
```

The measurements below used a smaller optimized Cargo harness that directly includes the same source/test files through their module layout, with every dependency version present in the workspace lockfile (`phonenumber 0.3.10+9.0.33`, `regex 1.13.2`, `once_cell 1.21.4`). Host: macOS 15.8.3 x86_64, Rust 1.100.0. This is source-level evaluator evidence, not a gateway HTTP benchmark or a wall-clock guarantee. Each shape has 32 warmed whole-candidate samples after four warm-ups; the row probe measures 32 candidates one row at a time, 19,200 row calls across all ten shapes.

| Representative shape | Original whole-candidate p50 / max | Resumable whole-candidate p50 / max | Warm row p95 / max |
| --- | --- | --- | --- |
| 85 two-digit words | 12.396 / 20.094 ms | 10.798 / 14.848 ms | 0.213 / 0.330 ms |
| 84 words in six-word groups | 12.649 / 19.426 ms | 10.697 / 12.847 ms | 0.243 / 0.517 ms |
| 85 words with U+3000 spaces | 12.896 / 18.593 ms | 10.613 / 14.218 ms | 0.206 / 0.777 ms |

Do not infer a throughput improvement from differences between these single-host runs. The useful change is a resumable work unit. The largest observed warmed row was 0.777 ms; row timings exclude candidate setup and final reconstruction. Cold first whole-candidate calls took 187.973 ms before the refactor and 177.615 ms afterward, including library initialization. A row cannot preempt that initialization or an individual parser call; this remains a separate limitation, not a solved latency guarantee. Earlier unoptimized CI probes were substantially slower and are not production timing estimates.

The probe asserts that every fixture is exactly one complete regex-selected candidate. Two initial fixtures exceeded the existing character bound and were shortened to nine US/CA repetitions and six IL/IN/BR repetitions; those assertions and the recognizer limit were preserved. All ten final optimized probe shapes passed. The temporary later-word discovery probe was replaced with a fixed regression: `+49 30 1234` is selected as one shorter number, while adding `5678` changes the selected match to `+49 30 1234 5678`.

## Admission and shared engine

The implementation selects the phone engine for exactly one effective response guard with messages scope, exactly one YAML `builtin: phoneNumber` rule, YAML `action: reject` or `action: mask`, and the existing YAML setting `streaming: Enabled`. The client operation must be streamed Chat Completions, including providers translated into that client format. This is the narrow capability delivered by SG-18; it is not a claim of upstream or released-package availability.

Reject inspects each choice’s `content`, `refusal`, `reasoning` and `reasoning_content` as independent channels. Mask supports `content` and `refusal`; nonempty reasoning terminates the operation without releasing that event. Mask uses the fixed `<PHONE_NUMBER>` marker and original-source edits through the existing projector. It does not restore original values. Tool payloads and vendor metadata remain outside messages scope.

SG-22 also uses this unchanged per-stage proof in [ordered built-in masks](streaming-safeguards-ordered-masks.md). SG-23 also shares this scanner across [multiple built-in Reject guards](streaming-safeguards-multiple-guards.md), retaining configured rejection order. Other valid Enabled custom, Audit or mixed-action guard policies retain the legacy window path and do not inherit this proof. Unsupported Enabled Mask combinations are rejected. Ordinary non-streaming phone recognition is unchanged. There is no new public setting, default or execution mode, and no automatic fallback to Buffered. [Buffered](streaming-safeguards-buffered.md) remains an explicit choice.

## Runtime acceptance gates

- All current phone fixtures, especially adjacent numbers, international formats, tabs and newline boundaries. Compare exact spans and full Mask output with the unchanged complete recognizer/Buffered path.
- Every delta split and HTTP byte split of candidate prefixes, parentheses/plus signs, digits and Unicode Zs. Distinguish the leading consumed scalar from capture 2; include a four-byte prefix and real-stream-start `^` behavior after repeated compaction.
- Full raw 771-byte candidate; conservative-width proof; 255-tail-character boundaries with ASCII and multi-byte Zs; a longer phone-looking run showing the original regex's greedy bounded-window segmentation and raw cursor behavior.
- Invalid raw candidates followed by plausible numbers, ensuring no restart inside a consumed capture or reuse of its prefix. Capture-length exhaustion is existing recognition behavior, not permission to reconstruct a different long candidate.
- Whole-candidate DP alternatives: add later words that change the earlier optimum, ties preserving existing iteration order, regional ambiguity and trimming of trailing punctuation. Construct actual library-backed fixtures rather than asserting hypothetical differences.
- No candidate-prefix disclosure before an immutable whole-candidate verdict; progressive safe output and Mask after commitment; exact source offsets with Unicode, interleaved channels and several accepted numbers from one raw candidate.
- Retained-state retirement on long safe/invalid lists, genuine quota exhaustion, fair pending work and fallible EOF completion. Gated HTTP, cancellation, controls/BOM/CRLF/trailers and truthful guard outcomes must pass alongside all previous detectors.

SG-18 has eight scanner tests, eight actual guarded-body tests and six HTTP cases, including dense-candidate grouping at `B=4096` and exact multiple-result edit quotas. The local repository default-member regression suite passed; detailed counts and environment limitations are recorded in the [implementation evidence](streaming-safeguards-implementation.md#s4-increment--whole-candidate-phone-streaming-sg-18). The change neither improves phone accuracy nor certifies arbitrary contextual regexes, mixed policies, remote guards or other native protocols.

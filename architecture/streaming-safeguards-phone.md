# Incremental phone detector: proposed implementation contract

> [!IMPORTANT]
> **Design only; not implemented or admitted.** Do not enable a phone capability until its complete-recognizer oracle, whole-candidate proof and scheduler-cost gates pass. Reuse the existing Chat transport/projector; no phone-accuracy changes or generic regex framework. The [implementation plan](streaming-safeguards-implementation.md) records delivered capabilities separately.

## Actual source semantics

`policy/pii/phone_recognizer.rs::recognize` uses:

```text
(?i)(^|[^0-9])([+()]?[0-9][0-9\t\p{Zs}().\-+]{6,255})
```

The much larger `_r` compiled in `PhoneRecognizer::new` is unused and is **not** the recognized language or a source for the streaming bound.

The full regex match includes a consumed leading non-digit scalar, unless the `^` alternative matches at the real start of input. Capture 2 is the candidate passed to `split_numbers`. Complete `captures_iter` advances to the **full match end**, even if the candidate yields no valid number. The leading capture must affect scanner position but must not be masked unless it belongs to a returned number's actual span.

`split_numbers` operates on the whole capture 2, splits words using Unicode `\S+`, and chooses a dynamic-programming solution maximizing covered digits, then preferring fewer matches. Each proposed number spans at most six words and 32 **bytes**; candidates with more than 15 or fewer than seven ASCII digits are skipped. The parser checks US, GB, DE, IL, IN, CA and BR in that order and trims trailing non-ASCII-digit characters before returning a span. These decisions and tie behavior must remain unchanged.

**32 bytes is not a commitment/lookbehind bound.** Later words in the same candidate can change the DP solution for earlier words. Do not mask or reject an early apparent phone number until the candidate selected by the raw regex is immutable.

## Byte bounds

Quantifiers count characters, not bytes:

- Capture 2 has at most 257 scalars: optional ASCII prefix + one ASCII digit + 255 tail scalars.
- The full match adds at most one arbitrary non-digit scalar, which can take four UTF-8 bytes.
- In the locked `regex-syntax 0.8.12` table (`src/unicode_tables/general_category.rs::SPACE_SEPARATOR`), every `Space_Separator` is at/below U+3000. The current `regex-automata 0.4.19` dependency uses that table. The largest tail scalar is therefore three bytes. Actual current bounds are **767 bytes for capture 2** and **771 bytes for the full match**. A fixture reaching this raw bound is a four-byte non-digit prefix followed by `+1` and 255 U+3000 spaces; it need not be a valid phone number.
- A table-version-independent conservative full bound is **1026 bytes**: 4 + 1 + 1 + 255×4. Using that bound avoids silently becoming unsafe if a future Unicode table adds a supplementary-plane Zs character.

Recommendation: start with conservative 1026 for the proof and ordinary budgets, while testing the current actual 771-byte raw case. If choosing 771 for latency/resource reasons, explicitly pin/test the Unicode-class maximum so dependency updates force revalidation. Do not call a conservative bound an actual accepted-phone length.

## Preserve one raw cursor and share the candidate evaluator

Unlike email, phone already has a finite raw candidate bound and one pattern. A concrete `PhoneScanner` with one checked original-byte raw cursor is enough; a second handwritten FSM would duplicate the regex and its consumed-prefix behavior.

Minimal source extraction:

1. Move the active candidate regex to a module-level shared static/constant. Keep the pattern text unchanged.
2. Extract `PhoneRecognizer::evaluate_candidate(run: regex::Match)` from the existing best-match closure/region logic plus `split_numbers` call. Complete `recognize` and streaming both call it. Keep `split_numbers`, ordering, scores, parser calls and final result sorting/deduplication semantically unchanged. This is essential: do not copy the DP or regional parsing into another implementation.
3. The scanner uses offset-aware `captures_at`, records capture 0's start/end separately from capture 2, and advances the saved raw cursor to capture 0's end before candidate evaluation. Invalid candidates still consume the cursor.
4. Map evaluator results from local capture/context offsets to checked original offsets. Only returned phone spans become edits; capture 1 is merely scanner context.

Keep the real preceding scalar in the source context, but search at the saved raw cursor/context-search offset. Never prepend that scalar as new searchable input: that could reuse a non-digit prefix already consumed by the previous match. Never let a compacted buffer's index zero become an artificial `^` start. Only the original stream's zero offset may use that branch.

## First conservative commitment proof

Use a source frontier S at a UTF-8 boundary at/before N−1026, or N at genuine completion. Finalize a raw match only when its **full match start < S**, or at completion. Then its entire possible raw body and the context needed to fix greedy selection are present. All earlier possible raw matches are also settled.

After every settled raw match, advance the cursor to its full end, even if the DP returns no result. When there is no further settled candidate, advance the cursor to at least S, preserving a larger consumed-match end. Only then publish S. This is the card cursor principle applied to one capture-bearing regex, not an arbitrary-regex promise.

A settled raw candidate's DP output is immutable. Reject can terminate on any returned number. Mask can queue the returned original spans and reuse the projector even if a span ends beyond S. Returned spans within a DP solution are nonoverlapping; future raw candidates cannot overlap the already consumed full candidate. Phone does not need email's indefinitely open-domain identity.

A possible later optimization is to finalize a raw candidate as soon as a real class-ending character arrives, or when its maximum tail count is reached. The grammar makes that plausible, but it must be proved/tested separately from the conservative start-frontier method. Do not equate a temporary HTTP/SSE end with either condition.

## Limits and cooperative work

Retained source context is finite under cursor compaction; allow UTF-8 alignment and the preceding scalar on top of the selected raw bound. Preserve aggregate channel context, raw wire, JSON, field/component and output budgets. Do not retain long invalid raw chains merely to remember iterator advancement.

Phone evaluation is substantially more expensive than the SSN/card scans. A capture can contain many words, and the DP examines up to six-word spans across seven regions. This is still bounded, but a 4 KiB input quantum is **not** evidence of acceptable poll latency. Parse-cost profiling must accompany the source proof.

Count completed raw candidates before evaluating them, including invalid candidates, and cap work per scheduling step. Use the reviewed positive raw minimum (at least seven bytes, conservatively including the initial zero-width-prefix case) when deriving an input quantum; do not use the number of final accepted phone spans as the work count. A small raw candidate may still evaluate multiple spans, and EOF can expose several previously held candidates at once.

Implementation ordering for cost:

- Benchmark the existing evaluator on bounded worst-case captures first (many short words, repeated near-valid numbers, six-word combinations, varied regional parses).
- If the existing bounded step is too expensive, add a **phone-only pending candidate evaluation position** so the common scheduler can process one complete candidate per step, including at EOF. Keep unprocessed candidate source held and advance commitment only after it has been evaluated. Do not solve this by silently dropping DP alternatives or regions, by relying on a wall-clock check after expensive work, or by introducing an unbounded task queue.
- Keep candidate-work quota separate from retained edit-slot capacity. A candidate may produce several disjoint phone spans; charge those actual queued spans before insertion. An operation that genuinely exceeds retained mapping capacity still fails closed.

This performance gate is part of readiness, not an optional warning to add after enabling the cell.

## Admission and shared engine

Add only the exact single `phoneNumber` rule, Reject/Mask, messages scope, client Chat Completions once ready. Keep the current field contract: four simple fields for Reject; content/refusal for Mask, rejecting nonempty reasoning. The marker is `<PHONE_NUMBER>`.

Phone can live in the closed channel-state selection alongside finite/card and email, or in the finite implementation if its capture/DP scanner remains explicit. Do not force it through card's `find_at`-only helper, which loses capture 2 and the consumed prefix. Reuse source offset/projection primitives where they are genuinely identical. Keep one admitted capability and one transport body constructor.

## Required oracle and adversarial tests

- All current phone fixtures, especially adjacent numbers, international formats, tabs and newline boundaries. Compare exact spans and full Mask output with the unchanged complete recognizer/Buffered path.
- Every delta split and HTTP byte split of candidate prefixes, parentheses/plus signs, digits and Unicode Zs. Distinguish the leading consumed scalar from capture 2; include a four-byte prefix and real-stream-start `^` behavior after repeated compaction.
- Full raw 771-byte candidate; conservative-width proof; 255-tail-character boundaries with ASCII and multi-byte Zs; a longer phone-looking run showing the original regex's greedy bounded-window segmentation and raw cursor behavior.
- Invalid raw candidates followed by plausible numbers, ensuring no restart inside a consumed capture or reuse of its prefix. Capture-length exhaustion is existing recognition behavior, not permission to reconstruct a different long candidate.
- Whole-candidate DP alternatives: add later words that change the earlier optimum, ties preserving existing iteration order, regional ambiguity and trimming of trailing punctuation. Construct actual library-backed fixtures rather than asserting hypothetical differences.
- No candidate-prefix disclosure before an immutable whole-candidate verdict; progressive safe output and Mask after commitment; exact source offsets with Unicode, interleaved channels and several accepted numbers from one raw candidate.
- Retained-state retirement on long safe/invalid lists, genuine quota exhaustion, fair pending work and fallible EOF completion. Gated HTTP, cancellation, controls/BOM/CRLF/trailers and truthful guard outcomes must pass alongside all previous detectors.

This stage preserves current phone behavior; it neither improves phone accuracy nor claims support for arbitrary contextual regexes or remote guards.

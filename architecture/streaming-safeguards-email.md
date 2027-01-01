# Incremental email detector: implementation contract

> [!IMPORTANT]
> This source-backed contract governs the SG-17 email implementation. Passing scanner tests alone does not certify a client API. Implementation and validation status belong in [the staged evidence](streaming-safeguards-implementation.md). Explicit Buffered mode and the separately owned email-token restoration feature remain separate.

## Source contract

`policy/recognizers/email/mod.rs` installs one pattern:

```text
[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+
```

`PatternRecognizer::recognize` uses that pattern's nonoverlapping `captures_iter`. There are no word boundaries, lookarounds, length limits, checksum/semantic validators, or context-word requirements. The existing marker is `<EMAIL_ADDRESS>`.

Preserve these exact semantics. Leading/trailing dots in the local part, consecutive local dots, single-letter domain suffixes, numeric labels and leading/trailing domain hyphens may match. Non-ASCII letters are delimiters for these explicit ASCII classes, not an invitation to add IDNA or Unicode-address handling. This is not an RFC-accuracy change.

Both the local run and domain labels are unbounded. **No finite overlap suffix or maximum-email-length constant is a proof.** An unfinished local run can become part of an email arbitrarily later, so withholding it until resolution or failing a resource budget is unavoidable. Do not silently truncate it or introduce an RFC length limit.

## Concrete engine

Use a small email-specific deterministic state machine that recognizes the reviewed pattern. Reuse the existing Chat classifier, source-coordinate component queue, event release projector, bounded wire/JSON accounting and terminal lifecycle. Do not create another SSE parser/body or a generic streaming-regex engine.

The exact alphabet is small:

- L, the local class: ASCII letters/digits plus `_ . + -`.
- D, the domain-label class: ASCII letters/digits plus `-`.
- `@` is outside both classes; `.` belongs to L but separates domain labels.
- Every other complete Unicode scalar is a delimiter. Do not process incomplete UTF-8 bytes as delimiters.

Track source offsets, not a growing copy of the candidate text. The state contains:

- Search: optional start of the current maximal L run.
- Domain: local/email start, start of the fallback L run immediately after `@`, whether the initial D label exists, whether one dot is waiting for its following D character, and the last valid match end if any.
- Original observed/committed positions and at most a pending-dot offset; all arithmetic checked.

These are a handful of explicit states, not a parser framework. Avoid repeatedly running the whole regex over a growing prefix: that creates quadratic rescanning up to the buffer limit.

## Recognition and exact iterator behavior

### Before any valid match

Hold the maximal L run: it might become the local part. On `@` after a nonempty run, enter the domain states. A first D label alone does not match. The first D character after a domain dot establishes the first valid email prefix.

An unsuccessful domain does not discard its entire suffix. The bytes since the failed candidate's `@` can be the local run of a later email. Preserve its start without rescanning/copying it. For example:

- `a@b@c.d` matches `b@c.d`.
- `a@b..c@d.e` matches `b..c@d.e`.
- `a@b+c@d.e` matches `b+c@d.e`.
- `a@@b.c` has no match.

When a real delimiter ends all possibilities, commit the nonmatching prefix. When the fallback run can still become an email, advance commitment only to its start.

### Once a valid prefix exists

A valid prefix cannot be invalidated by later input because the regex has no right anchor or boundary. The domain match can grow, but the already matched bytes remain covered by the same leftmost match.

- Reject may terminate immediately when the first valid prefix is established; no final domain delimiter is needed.
- Mask creates an open component at the original local start. Extend its end through subsequent D characters. A dot alone is **not covered** until its following D character arrives. Commit covered source progressively and emit the marker once through the existing projector.

On a domain-ending character, finalize the first match at its last valid end and resume searching **at that end**, preserving complete `captures_iter` nonoverlap. Do not let already consumed domain bytes become a new overlapping local part:

- `a@b.c@d.e` matches only `a@b.c`; do not invent `b.c@d.e`.
- `a@b.c+d@e.f` matches `a@b.c`, then `+d@e.f`.
- `a@b.c..d@e.f` matches `a@b.c`, then `..d@e.f`.
- `a@b.c.@d.e` matches `a@b.c`, then `.@d.e`.

The last example is important: when a pending dot is followed by `@`, the dot must be reinterpreted as a nonempty local run for the next candidate. Merely dropping `@` as a delimiter would miss the second match. Reprocessing at most the pending dot and current scalar is sufficient; no unbounded history replay is needed.

## Commitment and mask components

Before the first valid prefix, commitment stops at the earliest still-viable local start. After a valid prefix, matched source is irrevocably covered and may be committed even while its component grows. Keep one pending domain dot uncommitted until it is either included in the match or reinterpreted by Search.

Every newly emitted source interval must preserve the original component start. Extend the existing retained component in place; do not append a duplicate marker interval on each domain character. Later distinct regex matches are separate components even when their source boundaries are adjacent. The existing strict-overlap rule is compatible with this.

A lifecycle detail needs explicit treatment: the projector must not retire an email component just because `released >= current_end`. Unlike cards, an email can legally grow from that exact end after release. Keep an explicit open/closed flag or equivalent scanner-owned component identity, and retire only after closure **and** source release. Card's inference of closure from its stable-start frontier does not apply to an unbounded email domain.

For example, after releasing the marker for `a@b.c`, later `om` must extend the same component, not emit another marker. After a terminating `+`, the component closes; a following `d@e.f` belongs to a new match beginning at the plus. Pending-dot handling must defer closure until its interpretation is known.

This is the main required projector-lifecycle addition. Keep it concrete and local to the channel's source-edit queue; do not add a global edit bus.

## Resource contract and fairness

An unbounded unresolved local part or pre-valid domain cannot be released safely. Account its original byte length against existing per-operation working/retention budgets, even if the recognizer state stores only offsets. The body may hit its raw-event/association limits first; all such exhaustion must fail inspection without original replay. Do not claim every arbitrarily long address or local-looking word will succeed.

Once a valid email prefix exists, long domains should progress with bounded text state and one open component. Keep explicit limits for disjoint components, field/event associations, changed JSON and prepared output. An extension consumes no new component slot.

At true completion:

- an invalid candidate becomes safe original text;
- a valid match closes at its last valid end;
- a trailing unaccepted dot remains original text;
- all components close before final source release, preserving DONE/EOF/trailers.

Process bounded scalar/byte quanta and yield through the existing scheduler. Avoid collecting one extension per input character: aggregate extensions within a quantum and charge a slot only for a new component. Derive any candidate-work cap so a large legal delta does not fail merely because the gateway selected a larger internal batch. Maintain small-quota errors explicitly rather than hiding provider grouping failures in tests.

## Smallest integration surface

1. Add `policy/recognizers/email/stream.rs` with the concrete state machine and source-progress result. Test it against the unchanged complete recognizer before admission.
2. Add a closed channel-state wrapper for finite detectors versus email, exposing the existing observed/commit/append/finish interface. Keep email out of `reviewed_max_bytes`; do not invent an infinite/sentinel width or silently select a default engine.
3. Extend channel source components with explicit open/closed lifecycle for email. Preserve card/SSN/SIN behavior and reuse the same projector/replay helper. An open component may need to survive release through its current end.
4. The capability selector admits exactly one `email` built-in with Reject/Mask and messages scope. Reuse the existing one capability-bearing runtime plan and body constructor. Initial field/protocol contract stays unchanged: Chat four simple fields for Reject, content/refusal only for Mask, nonempty reasoning rejected for Mask.
5. UI/docs name the actual `<EMAIL_ADDRESS>` detector replacement and limits. Do not call this reversible tokenization; per-request marker restoration remains on its separately owned feature branch.

The FSM is a reviewed implementation of one stored pattern. Keep the complete regex definition centralized and documented as coupled to its proof. Tests should compare class behavior across all ASCII bytes, full recognizer intervals, and whole-field Buffered output; future regex changes require updating/revalidating the FSM rather than silently widening admission.

## Required independent tests

- Every split, one-byte HTTP partitions and Unicode-scalar boundaries for normal and unusual currently accepted addresses. Include all examples above with exact expected intervals from the original recognizer.
- Non-ASCII neighbors and separators; ASCII-only domain/local classes; no artificial word boundaries; local `._+-` behavior; numeric/hyphen labels and multiple domain dots.
- Early valid prefix followed by more domain text, another label, plus, underscore, `@`, repeated dots, non-ASCII and genuine EOF. No early release of the unaccepted trailing dot.
- Mask marker once after actual early wire release, then domain extension; closed component followed immediately by another email candidate; multiple choices/content/refusal interleaved.
- Unbounded local/pre-valid-domain candidate growth fails within explicit budgets without leaking a prefix. Long valid domains and long streams of separate emails retire state and stream progressively.
- Exhaustive/generated short structural combinations over representatives of L-only, D, dot, `@` and hard delimiters, compared with the unchanged regex `captures_iter`; this catches fallback/nonoverlap errors that a few email examples miss.
- Complete Buffered single-rule output parity, per-prefix coverage privacy checks, exact unchanged SSE controls, pending-dot EOF, trailers, parser errors, resource failures, cancellation and truthful metrics. Existing finite-detector tests remain green.

Publication must distinguish the exact reviewed detector cell from complete email-address accuracy and from reversible token restoration.

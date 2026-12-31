# Built-in delimiter commitment and bounded card draining

> [!IMPORTANT]
> SG-21 implements and locally validates this prerequisite for ordered Mask pipelines. SG-21 itself does not admit those pipelines; the subsequent [SG-22 integration](streaming-safeguards-ordered-masks.md) uses this prerequisite. Buffered remains an explicit operator choice; there is no silent fallback.

The existing Mask markers end in actual `>` text: `<SSN>`, `<CA_SIN>`, `<CREDIT_CARD>`, `<EMAIL_ADDRESS>` and `<PHONE_NUMBER>`. A downstream detector must inspect each marker normally, then release its harmless bytes before the upstream masked component necessarily ends. Otherwise a long email domain or connected card component may produce only one short marker, while the next detector waits for its conservative lookahead and the original event queue grows.

This optimization applies to real `>` characters in inspected text. It does not recognize an opaque marker type, synthesize a delimiter, bypass detection inside markers, or interpret an event/field boundary as semantic completion.

## Finite detectors

SSN and Canadian SIN patterns cannot span `>`. Normal recognition runs with actual left/right context. The commitment frontier can then advance through the rightmost actual `>` in searchable context, while preserving provisional suffixes after it and the true predecessor for later Unicode word-boundary checks. Mask still projects only finalized complete matches; Reject still stops on a settled finding.

Card patterns also cannot span `>`, but advancing through it can expose raw matches from the retained 68-byte horizon. A one-byte delimiter can therefore require more work than the old input-only batch bound predicted. Genuine EOF has the same burst problem.

The shared card walker keeps each pattern's existing raw cursor and initializes one bounded next-match head per stored pattern at the start of a drain step. Selecting a head refills only that pattern within the step. Each step consumes at most the current raw-candidate work allowance, advancing a selected pattern's cursor before checksum filtering. Source-ordered steps preserve invalid-match suppression and overlap coalescing. Commitment stops at the next unconsumed raw start until all earlier candidates have been evaluated; equal-start heads must all settle before that position is released.

Resuming work must preserve the same final spans as the complete recognizer. The raw count is a per-step work/storage bound. Actual retained edit/component and byte limits still apply: bounded draining must not silently allow unbounded results. The direct strict-quota scanner interface can still reject incomplete work requested as a single operation; the gateway runtime resumes its owned operation when retained state fits.

## Phone's distinct raw and privacy positions

The unchanged phone regex consumes a non-digit prefix before its captured digit run. A released `>` can therefore be the raw prefix of a future phone candidate. It is safe to release that punctuation, but unsafe to discard it from subsequent raw searching or treat a following run as finalized merely because its raw start precedes the released position.

The pending target separates:

- A **raw-start cutoff**: raw candidates starting strictly before this position have a proven final endpoint. It combines the existing maximum-width proof with the position of the last actual `>`.
- A **privacy release endpoint**: the monotone safe release position, which may include that `>`.

Search uses the saved raw cursor. Finishing a target advances that cursor only to the raw cutoff and retains the actual predecessor. A candidate starting on the delimiter remains provisional until the width proof, a later real delimiter or genuine completion settles it. The captured run cannot start on `>` through the regex's start-of-input alternative, so retaining that byte at offset zero after compaction does not invent a new source beginning.

The existing whole-candidate evaluator and one-actual-row-per-poll scheduling remain required. For example, `>` followed by `212-555-0100` must remain provisional when later digits can invalidate the complete candidate.

## Shared scheduling and retention

Card and phone work share the existing pending-channel scheduler; there must be only one owned pending operation at a time. Completion of a Card member must continue with later members, including Phone, rather than marking the whole channel finished. Choice completion, DONE, raw EOF, errors and cancellation need this same ordering.

A pending Card context reuses the initial finite copy reservation and replaces the previous retained tail. Its bytes are charged while pending. Resume must not allocate another full context or charge the already-owned context again against a newly reduced allowance. A replacement tail is bounded by that original context. Source counts, temporary copies, retained components and pending metadata remain separate documented logical accounting dimensions; none is a process-RSS guarantee.

## Release gate

Required evidence includes:

- Every real marker through all five detectors and both actions, delivered before a paused provider continues.
- All scalar cuts, actual Unicode predecessors, finalized identifiers before `>` and provisional identifiers after it, compared with complete recognition/Buffered output.
- Marker release followed by sensitive-prefix holdback; a plain unfinished delta must not become a lexical boundary.
- Card invalid raw-match suppression, overlapping accepted chains, small per-step work allowances, genuine retained-result exhaustion, and bounded resumption at both delimiter and EOF.
- Phone consumed-prefix retention, later-word/digit changes, repeated compaction and the unchanged row/cancellation guarantees.
- Multiple detector members and channels finishing without overlapping workspaces, premature trailers, duplicate outcomes or original replay after failure.
- Actual gateway HTTP tests that gate provider continuation on client-visible marker delivery.

These tests prepare the ordered Mask pipeline. That later pipeline must still preserve raw rule order and duplicates, transformed-text semantics, field ownership and bounded progress through actual long upstream components.

## Evidence scope

The delimiter gate covers all real markers at the scanner/body layer and ten actual HTTP cases (five built-ins, Reject and Mask). HTTP provider continuation waits for the client to observe `<EMAIL_ADDRESS>`, then supplies split sensitive text. A small-budget Card+Phone fixture forces multiple raw-candidate drain steps through choice completion and DONE across fields/choices, observes actual work/copy sites and checks the later Phone verdict.

Cancellation is executed with unresolved retained Card data and after the first actual Phone row following a Card drain. Dropping the body midway through an owned Card drain is source-reviewed through ordinary owned values, not directly exercised by this stage. SG-22 subsequently adds an actual guarded-body test that observes and cancels an owned pending Card drain. No process-RSS or hard per-poll latency guarantee is claimed.

# Streaming safeguards implementation plan

Maintainer quick reference: [fix list and review map](streaming-safeguards-review-map.md).

> [!IMPORTANT]
> This is staged work based on `main` at `bca645ec`. The [architecture](streaming-safeguards.md) defines the target contract; a stage is complete only when its acceptance evidence is recorded. Documentation, a draft PR or containment fixes alone do not certify safe incremental enforcement.

Tracking: [Luxms issue #4](https://github.com/luxms/agentgateway/issues/4) and [draft PR #5](https://github.com/luxms/agentgateway/pull/5), targeting fork `main`.

Prepared with substantial AI assistance. The [test plan](streaming-safeguards-tests.md) is the acceptance specification. Keep this plan's completion statements synchronized with actual implementation and test results.

## Base and dependency boundaries

The earlier review examined another revision containing email tokenization. The current `main` base does not contain that feature. Reproduce findings against this base before changing code; earlier copied-source probes are supporting evidence, not current end-to-end verification.

Do not import tokenization, branding, packaging or deployment changes into this branch. Preserve the tokenization implementation on its owning branch. Verify shared-helper adoption in a separate integration checkout and branch, rather than importing the feature here. Do not push these adjustments to a branch backing an existing upstream PR: that would publish upstream as a side effect, outside this task. Small shared transport, identity and protocol helpers may eventually serve both consumers, but exact-marker restoration and detector candidate recognition remain separate engines. No compatibility layer for a never-merged tokenization configuration is required here; existing upstream streaming and guard configuration does require an explicit migration contract.

Changes are developed and reviewed on a scoped `feat/` branch and published to the Luxms fork first. A draft PR targeting fork `main` is a review vehicle, not authorization to diverge the mirror or deploy. Integration into the release branch and upstream publication remain separately tracked. Keep feature branches until merged into both release and upstream branches.

## Stage status

| Stage | Scope | Current status |
| --- | --- | --- |
| S1 | Containment and truthful diagnostics | Implemented and independently reviewed; local validation below, GitHub CI unreported |
| S2 | Small protocol/channel/release helpers | Shared bounded SSE scheduling/replay, Chat, Responses, Messages and GenerateContent identities, SSN/SIN/card/email/phone commitments, ordered pipelines and semantic-error reporting implemented; separate token-restoration helper compatibility locally validated on an isolated branch; broader protocol expansion remains follow-up work |
| S3 | Explicit Buffered execution | Local and remote messages-scope guards implemented for Chat Completions, native Responses, native Messages and native GenerateContent and locally validated below; other representations remain open |
| S4 | Proven incremental built-ins and masks | Ordered built-in Mask/Reject/Audit messages guards implemented for Chat, native Responses, native Messages, native GenerateContent and admitted Realtime text/transcripts; Chat reasoning mutation, remote/custom and other protocol cells remain open |
| S5 | Additional protocols, tools and Realtime | Responses Buffered and incremental delivered (SG-28/31); [Messages Buffered and incremental](streaming-safeguards-messages.md) delivered (SG-32/33); [GenerateContent Buffered and incremental](streaming-safeguards-generate-content.md) delivered (SG-34/36); Chat ToolInput Buffered/Enabled delivered (SG-37–39); native Responses function/custom input delivered in Buffered/Enabled (SG-40/41); Realtime framing/lifecycle and incremental built-in text/transcript delivered (SG-42–48); separate token-restoration integration locally validated in isolation; other native tools remain unsupported |
| S6 | Recognizer accuracy improvements | Separate follow-up work |

Implement stages in small independently reviewable commits. A stage may be split further; tests and truthful capability declarations ship with the behavior they describe.

## S1 — Containment

**Purpose:** remove specific silent bypasses without implying that flat windows are repaired.

* Replace streaming Mask-to-Allow with an explicit unsupported mutation failure. Reject known unsupported effective configurations before provider invocation where possible; keep a runtime defense for dynamic guard results.
* End protected streams on oversized or malformed protected events rather than forwarding them unchecked. Distinguish recognized control/usage events from missing inspection support; do not indiscriminately reject every unknown metadata field.
* Make upstream errors, inspection errors and rejections terminal. Clear held original content, preserve data-before-trailers ordering and prevent output after failure.
* Expose current streaming state and limitations in diagnostics/UI within the actual implemented scope. Do not add Buffered enum acceptance or advertise verified Enabled prematurely.

**Completion:** targeted production-code tests prove each changed failure path cannot release its held original bytes; ordinary control events and unaffected/Disabled traffic still work; configuration diagnostics identify the unsupported rule/operation; independent review checks error/logging semantics. Record remaining channel, context, prefix and terminal-copy gaps explicitly. Passing S1 is not an assertion that every protected stream fails closed in every situation.

**Compatibility:** preserve existing service failure-mode semantics outside the changed unsupported path. A local parser/representation error must not be treated as a remote service outage eligible for FailOpen. Keep diagnostics distinct from a detector finding. Do not recommend a Buffered migration as immediately available until S3 exists.

## S2 — Protocol, channel and release infrastructure

**Purpose:** establish the representation needed for both correct whole-response replay and incremental release, initially for Chat Completions.

* Introduce a compact capability/compiled-plan boundary, carrying mode and selected operation instead of a boolean. Retain existing Enabled/Disabled configuration behavior at this stage.
* Add lossless views over original events with explicit channel identity and append/end/snapshot/control semantics. Reuse the decoder and lifecycle patterns; do not repurpose the lossy conversion IR.
* Add bounded ordered pending events, true content offsets and original-to-transformed edit mapping. Account for whole-event head-of-line retention.
* Keep helper extraction narrow. A second consumer must demonstrate the shared contract before relocating or generalizing it.

After channel isolation, make decoder consumption the scheduling boundary: feed bounded portions of one upstream frame, process one decoded event at a time, and trigger evaluation from consumed wire/text rather than all bytes already fed. Track original wire slices for exact release and keep an unread upstream slab distinct from copied working storage. Account for CR/LF and ignored-field overhead separately from the decoder's event-line limit. Add cooperative polling and tests for exact output, high-water accounting, transport partitions, cancellation and many tiny events. These bounds must not turn large network frames containing valid small events into protocol errors merely because of their grouping.

**Completion:** parser fixtures preserve non-content metadata and channel separation; chunk partitions cannot alter extraction; pending/parsed/raw retention limits are tested; lifecycle and backpressure tests use the actual body implementation. No helper implementation alone enables new public protection claims.

## S3 — Explicit Buffered execution

**Depends on:** S1 and S2.

* Add `Buffered` to the existing field and generated schema, plus mode-aware runtime/UI dispatch. Merge modes monotonically and validate effective known attachments transactionally; preflight dynamic formats before provider invocation.
* Collect within size/deadline budgets before committing response headers. Apply the complete existing ordered guard pipeline to semantic content.
* Replay sanitized deltas and all terminal copies while preserving representable metadata and identity. Reject remote output changes that the adapter cannot map safely.
* Start with Chat Completions text and explicitly representable mutation kinds. Publish that limited capability matrix; do not imply all remote guards or APIs are supported.

The existing request/backend/idle timeouts are optional. The initial Buffered operation must have an explicit overall request deadline, carried unchanged through collection, guard evaluation and replay preparation; an idle timeout alone is insufficient. Reject missing deadline support before the selected provider operation with an actionable diagnostic, rather than silently collecting indefinitely or inventing a default duration. Also retain the translated body/logger owner through the final verdict instead of consuming and dropping it before inspection.

Bound mutation growth inside the existing ordered regex pipeline, before each replacement allocation. An input-body limit and a final output check cannot prevent repeated replacement rules from expanding intermediate strings. Add a checked path to the shared implementation rather than a second regex engine, with per-field/aggregate accounting and a final serialized replay limit. Preserve the existing order and unrestricted callers outside the new bounded operation. A timeout cannot preempt a synchronous expansion loop, so both limits are required.

**Completion:** local mock-provider HTTP tests prove delayed headers, configured rejection status, sanitized client-parseable SSE, cancellation and bounded exhaustion. Multi-guard tests prove sequential semantics, including later guards matching replacement labels and earlier masks preventing later original-value matches. Old omitted/Disabled and Enabled configuration round trips remain valid with explicit diagnostics for unsupported operations. UI shows actual effective mode and its latency implication.

**Release boundary:** Buffered is always an operator choice. Do not make it an implicit upgrade path for existing Enabled configurations or expose it as a working option before these tests pass.

## S4 — Proven incremental built-ins and masks

**Depends on:** S2; use S3's complete pipeline as a behavioral reference.

* Define candidate grammars and commitment rules per detector. Preserve real left/right context and channel-end semantics. Email/phone require whole unresolved candidates with explicit exhaustion handling; a fixed overlap is not a proof.
* Connect recognizer frontiers to ordered event release. Preserve sequential guard semantics using transformed views and source mapping; unsupported combinations remain unavailable.
* Project cross-delta masks exactly once without corrupting JSON or losing metadata. Keep different channels independent.
* Admit each detector/action/protocol combination only when its proof obligations and tests pass. Bounded card/identifier syntax may be a first tranche, but that does not enable email/phone by implication.

**Completion per capability cell:** incremental detection and final mutations match the complete ordered pipeline for admitted input; all transport splits and provider segmentation cases satisfy the privacy invariant; real-boundary, long-candidate and overflow cases pass; later rejection cannot replay withheld content. Measure latency/memory and publish limits. An unresolved candidate can delay or reject a stream even under Enabled; document this rather than silently releasing it.

**Release boundary:** only tested cells carry the verified Enabled contract. Do not infer coverage from a detector being available in non-streaming mode or from a generic extractor accepting a protocol.

## S5 — Additional fields and protocols

**Depends on:** common machinery plus protocol-specific completion evidence; deliver separate changes.

1. Add Responses, Anthropic/Vertex and Gemini adapters for conversion paths actually supported. Cover final snapshots, refusal/reasoning and signed-content restrictions.
2. Add bounded complete tool JSON channels, semantic string visiting and valid reserialization. Numeric/key coverage and type-changing mutations require explicit support, not raw string replacement.
3. Repair Realtime response-ID lifetime and terminal copies; apply request mutations to the actual outgoing frame. Provide operation-level capability checks and explicit cancellation behavior.
4. Resolve shared-helper dependencies with the tokenization branch in a separate integration checkout. Keep any helper-adoption adjustments on that separate integration branch, preserving its marker engine, current privacy ordering and supported channel coverage without updating an existing upstream PR; rerun its own split and restoration tests. This main-targeted PR must not import the whole feature.

**Completion per adapter:** protocol-native fixtures and end-to-end local HTTP/WebSocket clients verify all advertised fields, aggregate copies, usage/finish metadata, errors and cancellation. Signed/encrypted or unrepresentable mutations remain explicit unsupported cells. No blanket blocking of unrelated API routes.

## S6 — Recognizer accuracy

Keep broader card prefixes/lengths, email syntax, phone interpretation and identifier validation separate from transport correctness. For each change, document intended positives/negatives, compatibility and false-positive tradeoffs. A correct streaming implementation of a limited recognizer is not a claim of universal sensitive-data detection.

**Completion:** independently reviewed detector fixtures and full-text/incremental equivalence tests reflect the new intended semantics; scope and documentation change together.

## Review and release checklist

Before marking any stage complete:

* Show the smallest changed behavior and its production-path regression test; avoid tests that merely assert a copied implementation.
* Review buffer ownership, identities, offset units, terminal transitions and sequential mutation behavior independently from the implementation author.
* Run the repository's required lint/test commands for the affected scope and required contribution checks; distinguish local execution, CI results and unrun tests. Use deterministic local providers rather than paid model calls.
* Update capability declarations, UI diagnostics and user-facing migration notes together. Do not claim headers, cancellation or WebSocket correctness based only on unit tests.
* Keep raw sensitive content out of diagnostics and fixtures synthetic. Record limitations and remaining stages in the draft PR/issue.
* Record what was committed/tested separately from what was merged, released or deployed. No automatic production changes are part of this plan.

The implementation can stop after an individually useful containment commit, but the tracked feature goal remains open until the declared target capability matrix has passed its gates. Shared code is justified by identical responsibilities and regression coverage, not by removing two superficially similar buffering loops.

## Implementation evidence — 30 December 2026

S1 containment is published on `feat/streaming-safeguards` in separate signed-off commits:

| Commit | Delivered change |
| --- | --- |
| [`2933dd68`](https://github.com/luxms/agentgateway/commit/2933dd68) | Terminal handling for malformed JSON, oversized/truncated SSE and upstream failures; data-before-trailers ordering; no Allow metric for never-evaluated guards. |
| [`c88d3174`](https://github.com/luxms/agentgateway/commit/c88d3174) | Known streaming regex masks fail configuration validation; dynamically returned masks reject with `streaming_mask_unsupported`, including a remote guard configured FailOpen. Effective merged policies are tested in both directions. |
| [`9fbb49aa`](https://github.com/luxms/agentgateway/commit/9fbb49aa) | Existing global Enabled/Disabled control, limitations and mask validation in the UI; resource preservation, file ownership and stale-write regressions. The shared flag's limited Realtime effect is explicitly described. |
| [`2c4c4da6`](https://github.com/luxms/agentgateway/commit/2c4c4da6) | Test-only boundary, Pending/resumption and mixed-FailOpen follow-up; final review gaps closed without production changes. |

The retained architect and new independent test engineer reviewed the Rust changes. The test engineer also reviewed the separate UI implementation. Review findings led to clearer mask diagnostics, no false Allow for never-evaluated guards, and unsaved-change/stale-write checks.

### Local validation

Environment: macOS, Rust 1.100.0, Node 26.15.0, pnpm 12.29.0. Package installations used the frozen lockfile. These results validate the combined S1 changes; they do not establish later-stage capabilities.

| Command / check | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples` | Passed. Standard test harnesses reported 4,810 passed and 6 ignored; the command also completed benchmark smoke targets. Includes 2,914 gateway unit tests and 443 gateway integration tests. |
| `cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true` | Passed. |
| `cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields` | Passed. Uses the repository lint flags with the same CI build profile. |
| `pnpm lint` in `ui/` | Passed: type checks, Biome and 53 UI unit tests. |
| `pnpm test:e2e --workers=2` in `ui/`, local `CI=1` | Passed: 88 browser tests, including five new streaming-settings cases. |
| Documentation links and `git diff --check` | Passed. |

> [!NOTE]
> PostgreSQL and Keycloak test dependencies were not enabled locally. The six harness-ignored tests are not an inventory of all dependency-dependent checks: some tests return early when their environment is unavailable. Browser configuration tests mock the API and do not prove PostgreSQL transaction atomicity. GitHub had no reported checks for this draft at the last verification; local `CI=1` does not mean GitHub CI ran.

### Remaining work

The final test-only follow-up covers deterministic upstream/evaluator Pending and resumption, explicit FailOpen combined with a separate strict rejecting guard in either order, wrapper-level exact limits with BOM/comments/ignored fields/multiline data, and safe content before oversized input plus an unfinished oversized line. The limit matrix includes every two-way transport split and bytewise delivery. All these tests passed against the production wrapper; they do not change the production fixes.

A guard that evaluated a clean window before a later parser failure can still retain an Allow observation for that evaluated window: current guard metrics summarize evaluations, not whole-stream inspection success. Full inspection-error observability remains separate work. Unknown valid JSON field classification, per-channel strict retention, and protocol expansion belong to the later stages, not new S1 claims.

The S1 milestone left S2–S6 open. The next S2 increment is described below. The old threshold/overlap release can still disclose candidate prefixes and invent lexical boundaries. Tool JSON, terminal copies and Realtime need their planned changes. `Buffered` is not an accepted configuration value yet. Email-token restoration has not been imported, rewritten or deployed by these commits.

No merge into `main` or `dranik`, upstream publication, release or production configuration change has occurred. The goal stays active and subsequent increments will update the same issue and draft PR.

### S2 first increment — Chat Completions channel isolation

Implementation and regression tests: [`0ed49e10`](https://github.com/luxms/agentgateway/commit/0ed49e10).

The post-translation runtime selects a Chat-specific inspection path only for a Chat Completions client request. Each explicit choice index has separate pending text and overlap for `content`, `reasoning` and `reasoning_content`. The existing extractor remains in use for other client protocols. A small borrowed field view serves the existing extractor and the new Chat state; it does not import tokenization or introduce a new protocol framework.

Known `reasoning_details` text and summary fragments remain inspected in a separate per-choice legacy bucket. They are no longer mixed with simple reasoning fields or other choices. This bucket still combines its own detail items and representations: item-level identity and signed-content handling need the later adapter work.

Nonempty inspected Chat text now requires an unsigned integer choice index; array position is never a substitute. Role-only, empty-text and usage-only metadata create no inspection channel. Invalid indices and exhausted channel capacity terminate the protected body without releasing held original content. Missing/unknown rich content shapes are not newly advertised as protected.

The retained channel-count limit is `max(1, floor(response_buffer_limit / 320))`: 256 bytes of overlap plus a nominal 64-byte identity/state charge. This is an internal bound derived from the existing response-buffer budget, not a new YAML setting or a claim about allocator RSS. Field identities remain counted for the body lifetime, including after clean windows are released; the cap counts fields as well as choices. Pending-byte accounting is constant-time per fragment, avoiding a scan of every retained channel on each network frame. Hard total retained-wire/accounting and cooperative-poll work remain open in S2.

One evaluator instance per configured guard remains alive for the response. All pending channel windows must pass before held events are released. Separate windows can increase remote guard calls and change their order; remote evaluators still see synthetic text windows rather than a full conversation or protocol-native choice IDs. Complete contextual enforcement remains part of explicit Buffered/capability work.

The architect and independent test engineer reviewed the production change and tests. Local validation on the same macOS/toolchain environment as S1:

| Check | Result |
| --- | --- |
| `cargo test --locked --profile ci -p agentgateway --lib llm::policy::streaming` | 56 passed; helper, legacy and actual body tests, including the real Email split matrix. |
| `cargo test --locked --profile ci -p agentgateway --test integration llm_streaming_guard_` | Five passed: cross-choice positive/negative, Disabled preservation, and native Responses pass/reject. |
| `cargo test --locked --profile ci --tests --benches --examples` | 4,823 passed, zero failed, six ignored across standard harnesses; includes 2,922 gateway unit and 448 gateway integration tests. Benchmark smoke targets and examples also completed. This run includes the final test-client reuse and visibility/format cleanup. |
| Repository format flags and all-target Clippy flags under `--locked --profile ci` | Both passed. |

The S1 PostgreSQL/Keycloak and GitHub CI caveats still apply. No UI files changed in this increment; the prior S1 UI results were not rerun or represented as new results. This increment fixes cross-choice and simple-field mixing, not the candidate-prefix, artificial-boundary or full-response semantics addressed by later stages.

### S2 retention increment — bounded feeds and deterministic scheduling

Implementation and regression tests: [`3107c9dc`](https://github.com/luxms/agentgateway/commit/3107c9dc).

This increment replaces whole-frame copying with a cursor over one unread upstream frame and bounded, contiguous original-wire storage. A feed copies at most 4 KiB and stops at the first CR or LF. The existing SSE decoder alone interprets those delimiters and fields. That distinction matters for control-only records: a decoder call must not absorb a different set of later records merely because the transport grouped more bytes together.

Evaluation decisions use decoded text and the decoder-consumed wire prefix, not unparsed bytes from later events. Approved bytes are released in order; resulting HTTP body frames can be coalesced, while their concatenated SSE bytes remain unchanged. Thresholds and guard windows are independent of transport partitions, including control prefixes and split CRLF. This does not establish candidate commitment: the legacy window engine still has its known sensitive-prefix and artificial-boundary faults.

For the existing event line-byte budget `B`, this wrapper admits at most `4B + 8` bytes into its retained wire storage. Arithmetic is checked before polling upstream. The bound includes a prior consumed prefix below `B`, line-ending/BOM overhead for the current event, and lookahead needed to recognize an excess byte. Each feed checks remaining capacity before appending to both the wire and decoder buffers. Keeping one coalesced wire buffer costs an additional bounded copy and avoids allocating a queue entry for every one-byte transport fragment.

These are bounds on this wrapper's logical working buffers, not on process RSS. The unread source frame, upstream translation buffers, decoder auxiliary allocations, parsed JSON, allocator capacity and client-retained output are distinct. The per-channel state limit from the first S2 increment remains. Test high-water observations report unread input length separately; that length is not a measurement of its backing allocation capacity.

The buffering loop yields after 32 iterations or 64 KiB fed per poll. It wakes itself to resume, stops feeding while evaluation is pending, and does not poll upstream while its current input cursor has unread bytes. These limits do not preempt an individual JSON parse or arbitrary evaluator future. Normal EOF/trailers stop upstream polling but retain the upstream body through final inspection and delivery; rejection, parser failure and cancellation discard unread input and held content. Successful decoder EOF also preserves permitted control-only tails that remain in its source buffer.

The architect and independent test engineer reviewed the production changes and tests. Validation on the final source:

| Check | Result |
| --- | --- |
| Focused `llm::policy::streaming` unit tests | 68 passed, including 12 retention/lifetime tests and all previous streaming regressions. |
| Gateway integration filter `llm_streaming_guard_` | Six passed, including the combined-versus-gated provider-body test. |
| `cargo test --locked --profile ci --tests --benches --examples` | 4,836 passed, zero failed, six ignored across standard harnesses; includes 2,934 gateway unit and 449 gateway integration tests. Benchmark smoke targets and examples completed. The full run includes final fairness-resumption and server-task cleanup assertions. |
| Repository format and all-target Clippy checks | Both passed. |

The same unavailable PostgreSQL/Keycloak dependencies and unreported GitHub CI caveats apply. No UI files changed. S2 remains open for a mode-aware execution plan, content/completion classification, replay field associations and mutation budgets. The next implementation step carries the existing mode through runtime before adding the concrete Buffered collector. Incremental edit/commit mapping remains a later S2/S4 requirement; Buffered field coalescing cannot satisfy it. No Buffered value, mutation engine or new protocol coverage is enabled by this increment.


## S3 initial Chat Completions delivery

Core/runtime/schema/tests: [`406e60eb`](https://github.com/luxms/agentgateway/commit/406e60eb). UI and browser regressions: [`9470d14b`](https://github.com/luxms/agentgateway/commit/9470d14b).

The [Buffered operator guide](streaming-safeguards-buffered.md) defines the implemented capability cell and YAML/UI settings. `StreamingResponseGuardPlan` carries the admitted mode/deadline before provider dispatch; Realtime has an explicit admission check because it bypasses ordinary LLM request policies. Global/model mode merging is monotone, and shared fragments are checked intrinsically before effective-model validation.

The collector borrows the managed translated body, reconstructs complete per-choice fields, and retains original events/field positions. Existing ordered guards perform inspection; a shared bounded regex path checks intermediate replacement growth before allocation. Successful replay coalesces changed complete fields once and preserves unchanged wire. Local parser/representation/resource failures terminate the operation, and deadline failures map to the existing 504/Timeout classification. Recognized duplicate content in token log probabilities and unsupported signatures/shapes are rejected.

Independent review found and resolved the exact event-cap/terminal-marker boundary, logprob content copies, unsupported signature locations, request-only Realtime bypass, scheduler-dependent timeout classification, premature fragment validation, and duplicate JSON-key ambiguity in exact-wire replay. Existing usage accounting is preserved and may occur before the final verdict; retaining the body does not promise otherwise. The supported completed message/response-metadata context is supplied to guards and successful downstream processing; tool arguments remain excluded from this initial canonical model.

This is still an initial S3 cell: remote guard services and additional client protocols are not advertised. Incremental edit/source mapping, stable candidate frontiers, token-restoration integration, structured tools and recognizer-accuracy work remain in their later stages. The current Enabled window implementation has no new privacy guarantee from Buffered's tests.


### S3 local validation — 2026-12-31

The final Rust regression run used pinned Rust 1.100.0:

```sh
cargo test --locked --profile ci --tests --benches --examples
```

The 19 standard test harnesses reported **4,880 passed, 0 failed, 6 ignored**, including **2,969 gateway unit tests** and **458 gateway integration tests**. The new Buffered cells include **24 collector/regex cases**, **4 runtime ownership/deadline cases** and **9 actual HTTP cases**, plus policy ordering/admission/normalization regressions. The final run includes duplicate-key, scalar/numeric and nesting regressions; it supersedes earlier focused runs made before that review fix.

With pinned Node 26.15.0 and pnpm 12.29.0, `pnpm lint` passed (including **53 UI unit tests**), `CI=1 pnpm test:e2e --workers=2` reported **94 passed**, and the production `pnpm build` succeeded. Rust formatting and Clippy with the repository lint flags passed; the final Clippy run reported no warnings. After its assertion-style cleanup, the four runtime ownership/deadline tests passed again. Schema generation also succeeded with pinned Rust 1.100.0, adding the explicit Buffered enum value without unrelated generated changes.

> [!NOTE]
> PostgreSQL and Keycloak dependencies were not enabled locally; some tests skip internally in addition to the six reported ignored cases. UI browser tests mock configuration APIs. The Rust test build initially ran without embedded UI assets; the UI production build was verified separately. These results do not certify production PostgreSQL, identity-service or deployment behavior. GitHub CI status is reported separately in the draft PR.

## SG-11 — Strict JSON for existing Enabled inspection

Commit [`dd76a5d7`](https://github.com/luxms/agentgateway/commit/dd76a5d7) extracts the already tested Buffered duplicate-key parser into `policy/streaming_json.rs` and uses it in the existing SSE inspector's `take_text_delta`. Both legacy and Chat body variants now reject duplicate decoded keys before evaluation or release of the affected held wire. The normal JSON recursion/number checks and static duplicate-key diagnostic are retained. Buffered keeps its existing parse-error mapping.

This closes the specific last-key-wins ambiguity identified as SG-11. It does not change Disabled passthrough, service-failure FailOpen semantics, Realtime parsing, or the unresolved lexical-boundary limitations of legacy windows. Buffered remains an explicit operator choice.

The architect and independent test engineer reviewed the extraction and its two production callers. Three new body tests cover both wrappers across all two-part byte cuts and bytewise delivery, cleanup, no false Allow, escaped/nested keys and valid scalar metadata. Four real HTTP cases cover both duplicate-content orders, valid Enabled traffic and Disabled preservation. Existing Buffered tests remained unchanged.

Pinned Rust 1.100.0 validation on 2026-12-31:

| Check | Result |
| --- | --- |
| Focused `cargo test --locked --profile ci -p agentgateway duplicate` | 11 unit and 6 integration cases passed, including all seven new cases. |
| `cargo test --locked --profile ci --tests --benches --examples` | **4,887 passed, 0 failed, 6 ignored** across 19 standard harnesses; 2,972 gateway unit and 462 integration cases passed. |
| Rust formatting and repository Clippy checks | Passed; Clippy reported no warnings. |

No UI or schema files changed, so their S3 validation was not repeated. The full Rust build again reported missing embedded UI assets; PostgreSQL/Keycloak dependencies remained disabled and internal skips remain possible. Local results do not imply GitHub CI passed. The [review map](streaming-safeguards-review-map.md) keeps SG-11 separate from the earlier Buffered-only SG-09 protection.

The next behavioral increment is verified incremental SSN rejection, followed by masking, using one transport scheduler and the existing recognizer. Other detectors, ordered mutation pipelines and protocol expansion retain their separate completion gates; this containment fix does not close S4.

## S4 first capability — Single SSN Reject on streamed Chat Completions

The first incremental capability is delivered in [`424e7b73`](https://github.com/luxms/agentgateway/commit/424e7b73), with UI coverage text and browser assertions in [`db790061`](https://github.com/luxms/agentgateway/commit/db790061). The [incremental operator guide](streaming-safeguards-incremental.md) describes the exact effective-policy selection, YAML/UI settings, fields, timing, errors and resource budgets. This closes **SG-12 only for one SSN Reject/messages rule on client Chat Completions**; it does not complete S4.

`VerifiedChatSsnReject` is selected before provider dispatch. The existing `GuardedSseBody` retains one decoder, feed loop, upstream owner and terminal state machine, with separate private inspection engines. The new engine preserves per-choice/per-field source offsets, true Unicode predecessor context, unresolved suffixes and ordered event waiters. It never evaluates a provisional suffix as a complete string or switches to legacy windows after admission. Safe events can reach a client before provider completion. A match rejects without releasing any of its held source bytes; `[DONE]` and trailers retain their validated terminal order.

The fixed-width frontier uses the actual existing SSN patterns through offset-aware regex search; their complete-text `captures_iter` behavior and accuracy are unchanged. The shared `ChatEventState` extracts Buffered's existing shape/sequence checks for both production consumers, with a separate retained-metadata budget for long incremental streams. Invalid model/service-tier/role types fail earlier but the accepted input set remains unchanged. Shared errors use neutral Chat-stream wording; Buffered keeps its collector-specific diagnostics and final typed validation. The one Buffered test change only adjusts a typed SSN registry reference.

Independent architect and test-engineer reviews examined Unicode/context boundaries, offsets, queue retirement, termination, budgets and ownership. Review corrected false parser-error Reject and never-inspected Allow reporting before publication. Existing rejection rendering is shared, including CEL bodies. Clippy identified unnecessary inline size in the inspection-engine enum; boxing the new engine avoids imposing that large state on legacy streams. Final source includes this cleanup and bounded multi-step queue retirement.

### S4 local validation — 2026-12-31

| Check | Result |
| --- | --- |
| Initial focused `cargo test --locked --profile ci -p agentgateway --lib --test integration ssn` | 8 unit and 3 real HTTP cases passed. This filter is intentionally narrower than the full gate. |
| Final `cargo test --locked --profile ci --tests --benches --examples`, pinned Rust 1.100.0 | **4,914 passed, 0 failed, 6 ignored** across 19 standard harnesses; 2,996 gateway unit and 465 integration cases passed. Rerun after the final enum-layout and diagnostic cleanup. |
| Final Rust formatting and repository Clippy checks | Passed; final Clippy run reported no warnings. |
| `pnpm lint`, pinned Node 26.15.0 / pnpm 12.29.0 | Passed, including 53 UI unit tests. |
| Relevant local browser tests, `CI=1 pnpm test:e2e --workers=2 --grep 'streaming guardrail\|Buffered\|buffered'` | 10 passed, including the new exact-capability and legacy-limitation assertions. |
| `pnpm build` | Production UI build passed. |

The 27 added Rust cases comprise four frontier/oracle tests, six classifier tests, thirteen actual body tests, one admission test and three HTTP cases. The body tests include every byte partition of every SSN delta cut, Unicode boundary negatives, all four text fields, long responses, exact budgets, an 80-event blocked-queue recovery, 400 KiB active-event fairness, cancellation, errors after DONE and trailers. HTTP fixtures prove progressive delivery by refusing provider completion until the client receives committed safe content. No paid model service is involved.

> [!NOTE]
> PostgreSQL and Keycloak test dependencies remained disabled, and internal test skips remain possible. The Rust build reported its cached missing-embedded-UI warning; the production UI build was separately verified. Browser APIs are mocked. No schema settings changed. Local evidence does not imply GitHub CI, production deployment or native non-Chat protocol coverage.

The immediate next increment is SSN masking with cross-delta source edits, followed by the remaining detector proofs, ordered mutation composition and protocol/field expansion. Email-token restoration remains preserved on its separate feature branch and requires the planned independent integration work. No upstream publication, release-branch merge or deployment is part of this delivery.

## S4 follow-up — Incremental SSN Mask source edits

Source commit [`b0ffaf6a`](https://github.com/luxms/agentgateway/commit/b0ffaf6a), with UI support/tests in [`c4aed254`](https://github.com/luxms/agentgateway/commit/c4aed254), extends the exact single-rule SSN/messages cell with `action: mask` for streamed client Chat Completions content/refusal. It reuses the existing transport body, Chat classifier, finite SSN frontier and recognizer patterns. It does not introduce a second stream parser or duplicate the Buffered collector. The short review list tracks it separately as **SG-13**, preserving SG-12's original Reject evidence.

Masking retains original-source intervals until a complete edit is commit-safe. A finalized match crossing the conservative cut retreats that cut; only whole coalesced edits are published. The first affected field piece receives `<SSN>`, and covered text in later pieces is removed. Edit retirement waits until all original pieces through the edit end have been released. Prepared event replacements are bounded before original wire is split, and transformed lengths never change original offsets. Unchanged events retain their exact bytes.

The bounded JSON writer and SSE data-line rewriter move into `streaming_replay.rs`, immediately used by both Buffered and incremental Mask. Only these small helpers are extracted. Original decoded JSON charges, retained fields/edits, working text and prepared output have separate logical budgets; the [operator guide](streaming-safeguards-incremental.md) states their limits and synchronous serialization caveat. The candidate-span cap is checked before duplicate/overlap coalescing. This may fail conservatively before the final edit count is exhausted, rather than allocating unbounded candidate state.

The effective policy must have exactly one SSN/messages Mask rule. Unsupported inherited combinations fail validation; unsupported protected streaming client APIs fail preflight. Ordinary nonstreaming masking and explicitly selected Buffered retain their existing behavior. Nonempty reasoning is rejected before its event is released, including when a signature would arrive later. There is no fallback to windows or Buffered on shape, resource or projection errors. Mask metrics/logs require an actually prepared replacement; parser/resource errors do not fabricate detector findings, and prior sanitized output is never replaced by originals after failure.

The architect independently reviewed admission, source-coordinate projection, frontier overlap handling, state retirement and bounded preparation. The test engineer supplied independent complete-response/Buffered oracles and body/HTTP regressions. The final local regression gate used Rust 1.100.0, Node 26.15.0 and pnpm 12.29.0:

| Check | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **4,937 passed, 0 failed, 6 ignored** with the explicit Rust 1.100.0 tool path, across 19 standard harnesses; gateway unit 3,017 and integration 467. |
| Rust formatting with repository import/comment settings | Passed. |
| Repository Clippy all-target checks | Passed with the explicit Rust 1.100.0 tool path; no lint warnings. |
| `pnpm lint` | Passed, including **53 UI unit tests**. |
| Relevant streaming/Buffered browser tests, two workers with `CI=1` | **13 passed**, including implicit/explicit SSN Mask and combined-policy rejection. |
| Production `pnpm build` | Passed. |

The 23 added Rust cases comprise four Mask frontier tests, fourteen body tests, three configuration/merge/admission tests and two real HTTP tests. The first full run exposed one older mode-dispatch fixture that directly constructed an invalid Enabled arbitrary-regex Mask policy; changing that fixture to explicit Reject preserves its dispatch assertions. The corrected preliminary full run passed. Independent review confirmed the fixture correction does not weaken the protection. The local shell resolved Homebrew compiler/lint executables even when Cargo was invoked through `rustup run`; final validation explicitly prepends the Rust 1.100.0 toolchain bin directory. This avoids attributing a toolchain version from Cargo alone. Earlier local evidence entries recorded the requested Rustup toolchain; they do not by themselves verify which child compiler this shell selected. The test counts remain observed results, while the final run here verifies the effective compiler path. Minor lint-only test assertion/loop cleanup preceded the final pinned run, which passed all 4,937 cases again.

PostgreSQL/Keycloak dependencies remained disabled and internal skips are possible beyond the reported ignored cases. Browser configuration APIs are mocked. The preliminary Rust app build reported a cached missing-embedded-UI warning; the final pinned rebuild did not report it. Production UI output was also built separately. These local results are not a claim of remote GitHub CI success.

This completes one incremental mutation cell, not S2/S4 as a whole. Other built-ins, ordered transformed-stage composition, reasoning mutation, native protocol/tool/snapshot coverage, Realtime repairs and separate email-token integration remain open. Buffered remains the explicit option for complete-response rules; no upstream publication, release merge or deployment is authorized by this increment.

## S4 follow-up — Canadian SIN and a shared finite detector engine

This increment admits one Canadian SIN rule using Reject or Mask in the existing Chat capability, tracked as **SG-14**. The current `caSin` patterns are bounded ASCII bodies of 9 or 11 bytes with Unicode word boundaries. They have no checksum validator; complete recognition is unchanged. The shared frontier now requires an explicit closed `StreamingBuiltin::Ssn | CaSin` selection, with no default detector or arbitrary-regex constructor.

A single opaque `VerifiedBuiltinGuard` carries the selected detector/action from the effective policy into `StreamingResponseGuardPlan::VerifiedChatBuiltin`. Runtime checks it against the same guard selector before constructing the body. One body constructor replaces the separate SSN wrappers; source edits and serialization use the selected marker (`<SSN>` or `<CA_SIN>`). The scheduler, ordered event release, limits, metrics and field contracts remain shared. Reject inspects four simple message text fields; Mask supports content/refusal and rejects nonempty reasoning.

Only reviewed single-rule cells select this engine. Mixed Mask rules/guards remain invalid under Enabled; explicit Buffered promotion still works. Other valid Reject/Audit policies retain the documented legacy windows. Unsupported protected streaming client APIs still fail Mask preflight; ordinary nonstreaming behavior and unrelated endpoints are preserved.

Independent architect and test-engineer reviews found no source blocker. They checked fixed-width boundary reasoning, exact detector/marker selection, lack of a default inference, original-match overlap selection, opaque plan visibility and unchanged SIN accuracy semantics. The tests use current recognizers and Buffered as separate references, not copied pattern sets. The actual SIN overlap fixtures preserve non-overlapping regex iterator behavior through compaction.

Source/tests commit: `b6b9b7d7`; UI/tests commit: `2978991c`.

Final local validation explicitly selected Rust 1.100.0 compiler and Clippy in PATH, with Node 26.15.0 and pnpm 12.29.0 for UI checks:

| Gate | Result |
| --- | --- |
| Full Rust tests/benches/examples | **4,955 passed, 0 failed, 6 ignored**, across 19 standard harnesses; 3,033 gateway unit and 469 integration tests. |
| Repository Rust formatting | Passed. |
| Repository all-target Clippy | Passed with no lint warnings. |
| UI lint and unit tests | Passed, including **53 unit tests**. |
| Relevant streaming/Buffered browser tests, two workers with `CI=1` | **16 passed**. |
| Production UI build | Passed. |

The 18 added Rust tests comprise five SIN frontier/oracle cases, eight body cases, three configuration/merge/preflight cases and two real HTTP cases. They exercise every tested delta and HTTP byte split, Unicode boundaries, actual overlapping raw matches, selected-detector isolation, repeated compaction, exact budgets and progressive output before provider completion. Existing SSN and Buffered regressions also passed. PostgreSQL/Keycloak dependencies were not enabled and internal skips remain possible; browser configuration APIs are mocked. These local checks do not establish remote GitHub CI success.

This adds a genuine second consumer of the finite engine; it does not enable cards, email, phone, composed pipelines or other protocols. The next detector requires a separate proof for raw card matches and checksum filtering; it must not inherit SIN's fixed-width shortcut merely by adding an enum variant.


## S4 follow-up — Credit cards with raw-match retention

This increment is tracked as **SG-15**, extending the exact single-rule Chat capability to `creditCard` Reject and content/refusal Mask. Public modes, policy ordering and the existing complete recognizer remain unchanged. Source/tests commit: `356909a7`; UI/tests commit: `c921cae5`.

The existing regexes greedily select non-overlapping raw candidates before Luhn filtering. A rejected candidate can suppress a later overlapping candidate, so retaining accepted matches alone changes semantics. The reviewed maximum raw match width is 68 UTF-8 bytes because the patterns use Unicode `\d`; checksum-accepted ASCII candidates are narrower, but their width is not a valid search bound. Both card actions compute a conservative source cut. Reject stops when an accepted match starts before it, while Mask retreats across crossing raw candidates and commits complete accepted spans only. The scanner reuses the original stored patterns and Luhn validator. No copied pattern list, universal regex eligibility or checksum algorithm is introduced.

The shared scheduler, channel identity, original-coordinate projection and bounded replay remain the delivery path. Card Reject also receives fallible candidate/context budgets; raw overlap chains can retain more than one candidate width and must fail explicitly on exhaustion. SSN/SIN retain their existing boundary shortcut. Configuration/runtime/UI admit one selected built-in only; combined incremental Mask policies and other protected streaming protocols remain unsupported. Buffered remains explicit, including for arbitrary local regex rules.

The regression suite includes recognizer and Buffered oracles, invalid-raw suppression fixtures, provisional valid prefixes that become invalid, maximum-width Unicode candidates, every tested split, working/candidate limits and progressive real HTTP output. Independent architect and test-engineer reviews found no source blocker; the accepted-overlap limitation is recorded below.

Final local checks explicitly selected Rust 1.100.0 compiler/Clippy in PATH; UI used Node 26.15.0 and pnpm 12.29.0:

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **4,978 passed, 0 failed, 6 ignored**, across 19 standard harnesses; 3,051 gateway unit and 474 integration tests. |
| Repository Rust formatting | Passed. |
| Repository all-target Clippy | Passed, no lint warnings. |
| UI lint/unit tests | Passed, including **53 unit tests**. |
| Streaming/Buffered browser tests (`CI=1`, two workers) | **18 passed**. |
| Production UI build | Passed. |

The 23 new Rust cases comprise nine frontier cases, nine body cases and five HTTP cases. Existing admission/merge/preflight matrices now cover cards as well as SIN, without removing SSN tests. Complete recognizer and Buffered oracles exercise greedy candidates, invalid raw suppression, actual accepted overlaps, all tested delta/HTTP splits, per-step release privacy, exact quotas and lifecycle failures. Real HTTP verifies progressive output, provisional-prefix withholding and rejection of a continuing card list before provider completion.

PostgreSQL/Keycloak dependencies were not enabled; internal skips remain possible. Browser configuration APIs are mocked. GitHub CI is unreported, and these local checks are not remote CI certification. No upstream publication, release merge, deployment or production configuration change was performed.

Independent review found a practical distinction: routine repeated formatted cards can form checksum-valid Visa/Diners overlap chains, so complete Mask coalesces the entire list. Reject now has a separately proven early stable-match decision; it need not wait for that chain to end. At SG-15, Mask still failed safely if a connected component exceeded its working budget. The progressive open-component lifecycle below addresses that demonstrated limitation; this historical gate did not claim complete card-list support.


### Card connected-component design (implemented by SG-16 below)

The architect's follow-up design removes unnecessary raw-chain retention and allows a mask component to grow after its one marker has been emitted:

1. Keep one original-source scanner cursor per stored card pattern. Advance it through each stable raw match before Luhn filtering, preserving skipped invalid matches across compaction. A raw match is stable only when its start passes the 68-byte start frontier; validate pattern/cursor cardinality explicitly.
2. Publish that frontier without retreating across known accepted spans. Every match capable of covering bytes below it has already been settled; future matches can extend a component only to the right.
3. Merge newly settled accepted spans into the last retained channel edit when they strictly overlap. Preserve its original start so the existing projector emits the marker once, then suppresses subsequent covered fields. Adjacent components remain separate. Retire only after source release and the stable frontier pass its end.
4. Keep existing aggregate context/event/edit/output quotas and terminal ownership. A long connected component should occupy one interval; a pattern cursor must not require retaining all invalid source bytes. No new transport wrapper or public mode is needed.

Acceptance must replace the current routine-list exhaustion cases with progressive HTTP and Buffered-equivalent one-marker output far beyond the working budget. Long invalid raw chains must finish unchanged. Include late component extension, adjacent components, per-prefix coverage rather than a ban on committing inside an already-covered match, Unicode/provisional candidates, per-pattern skipped overlaps and all shared lifecycle tests. SG-15 did not implement or certify this design; the SG-16 evidence below covers its implementation.


## S4 follow-up — Persistent card scans and open mask components

**SG-16** is implemented in signed-off commit [d0bd4e81](https://github.com/luxms/agentgateway/commit/d0bd4e81). This increment corrects the demonstrated card-list limitation while retaining the existing single-rule admission and complete recognizer behavior. The architect and test engineer independently reviewed the source and regression contract.

The scanner preserves one source cursor per stored pattern and advances it through stable raw matches before checksum filtering. It publishes the stable-start frontier without retaining prior raw-match chains. Newly accepted source spans may extend beyond that frontier. The channel merges strict overlaps into the last retained component, preserves its original start for marker placement and retires only after source release and component closure. This reuses the existing wire projector and scheduler.

Raw candidates per scan and retained mask components have distinct quotas. An extension does not consume another component slot; new disjoint components are checked before insertion. Exact limits, genuine candidate/working exhaustion, full queues and head-of-line retention remain test obligations. No privacy or protocol guarantee is inferred from an internal helper alone.

The card scan quantum is also constrained by the existing raw-candidate budget. With five patterns whose non-overlapping raw matches are at least 13 bytes long, a stable-frontier advance of `D` bytes admits at most `5 * ceil(D / 13)` newly settled raw matches. UTF-8 alignment can add at most three bytes to the frontier advance. The implementation therefore limits an ordinary scan's input to `13 * floor(K / pattern_count) - 3` where positive, in addition to existing context and 4 KiB limits. This prevents a gateway-selected batch from exhausting `K` when smaller batches of the same admitted delta would pass. At SG-16, deliberately tiny quotas and terminal candidate bursts retained explicit budget errors. SG-21 supersedes that runtime batching limitation with resumable Card steps under the unchanged per-step allowance; actual retained-component, byte and output limits still apply.

The regression gate must compare one admissible approximately 2,000-byte card-list delta against many smaller deltas at the same `B = 4096`, as well as long lists exceeding total working storage. Tests must demonstrate the distinction between genuine quotas and avoidable batching artifacts rather than accepting the latter as the feature's limit.


Final local validation used Rust 1.100.0 with its compiler and Clippy directory explicitly first in `PATH`:

| Gate | Result |
| --- | --- |
| Full locked CI-profile tests, benches and examples | **4,986 passed, 0 failed, 6 ignored**, across 19 standard test harnesses; includes 3,058 gateway unit and 475 integration tests |
| Repository format and Clippy | Passed; final Clippy emitted no lint warnings |
| New regression cases | Eight added: persistent scanner/frontier, long raw/accepted chains, component lifecycle and progressive HTTP |
| UI and public schema | Unchanged in SG-16; prior SG-15 checks (53 UI unit tests, 18 relevant browser tests and production build) were not rerun |

The HTTP addition requires the client to observe the first marker before its provider can send another 600 events, far beyond the configured 4 KiB working budget. It then asserts the same one-marker result as complete masking. Body fixtures compare large and small deltas at identical limits, unchanged invalid-list wire, late extension, full component quotas and exact failure diagnostics. These gates also reran the existing SSN/SIN, Buffered and shared lifecycle tests.

The first full run exposed a fixture-size assertion: 400 repetitions produced 40,814 wire bytes, just below the intended 40,960-byte threshold. The fixture now uses 600 repetitions (61,214 bytes), preserving the threshold, matching patterns, delta grouping and oracle assertions. The test engineer independently checked this correction; production code was unchanged. The final full run above passed after that correction and repository import formatting.

PostgreSQL/Keycloak dependencies were not enabled; internal skips remain possible beyond the six ignored tests. Earlier browser configuration APIs were mocked. GitHub CI remains unreported; these results are local validation. No upstream publication, release merge, deployment or production configuration change was performed. S2–S5 remain open for their separately listed capabilities.

## S4 follow-up — Incremental email detector

SG-17 is implemented in [`412e1fee`](https://github.com/luxms/agentgateway/commit/412e1fee), with UI admission and regression changes in [`a080c3db`](https://github.com/luxms/agentgateway/commit/a080c3db). The [email contract](streaming-safeguards-email.md) describes the exact unbounded ASCII pattern, source offsets, fallback/nonoverlap semantics and budget proof. The existing complete recognizer is unchanged and remains the independent oracle.

A concrete email state machine shares the existing Chat transport, source-edit projector and terminal lifecycle. It holds unresolved local/pre-valid-domain bytes within the configured budget. A first valid prefix can Reject immediately; Mask emits one `<EMAIL_ADDRESS>` marker and extends its original-source component as the domain grows. Pending dots remain unresolved until classified. Explicit open-component identity prevents retirement at the currently released end, while finish-only closure releases the retained slot. The finite SSN/SIN/card engine retains its separate width proofs; email is not assigned an invented maximum address length.

The admitted capability remains exactly one built-in `email` rule with Reject or Mask, messages scope and client Chat Completions. Reject inspects four separate simple fields; Mask supports content/refusal and rejects nonempty reasoning. This is one-way masking, not the separate reversible email-token restoration feature. Buffered remains explicitly selected and optional; no inspection, representation or budget failure silently switches to it.

### SG-17 local validation — 2026-12-31

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,009 passed, 0 failed, 6 ignored** across 19 standard test harnesses; workspace benches/examples completed successfully |
| Gateway unit / integration harnesses | **3,075 / 481 passed**; includes 17 new scanner/body/component tests and five new email HTTP cases, plus one additional grouping case |
| `cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields` | Passed with no warnings, Rust 1.100.0 explicitly selected in PATH |
| Repository `cargo fmt --check` import configuration; `git diff --check` | Passed |
| UI lint/typecheck/schema generation/Biome and unit tests | Passed; **53 unit tests** |
| Selected streaming/Buffered browser regressions | **21 passed**; after strengthening one promotion fixture from email to unsupported phone, that test passed again (20 unchanged cases plus the final replacement case) |
| UI production build and final changed-file Biome check | Passed |

The final full suite and Clippy ran with frozen Rust/UI source hashes. The browser rerun initially timed out during test-server startup; limiting worker threads allowed it to pass without a product change. The initial Clippy pass found a single-element test loop after email admission; removing that loop preserved its phone-negative assertions, and the final pass was clean.

Independent architect, implementation and test reviews found no remaining blocker. Scanner tests enumerate 335,923 short structural strings against the original regex and cover ASCII class substitutions, Unicode cuts, fallback/nonoverlap, exact unresolved-byte quotas and open components. Body tests compare whole-field Buffered output across delta/HTTP partitions, with cancellation, pending-dot EOF, errors, truthful outcomes and independent channels. Real HTTP tests observe early rejection or masking while the provider is paused, grow a domain through 800 further events, and require both actions to withhold a 1,024-character unfinished local part until its domain arrives.

The full suite initially exposed an old SG-06 fixture assumption: 1,024 bare local-part characters cannot be considered safe output under the verified email detector. Its original explicit-regex/window case and assertions are preserved, alongside a new verified-email case with a real terminating space at the same wire-text length. The new unfinished-local fixture verifies the withheld case separately. Its initial Reject assertion used a success-only helper; it now asserts exactly one complete configured error event, with no content delta or DONE. The shared success helper was not weakened. These were test corrections; the reviewed email runtime did not change in response.

PostgreSQL/Keycloak dependencies were not enabled; internal skips remain possible beyond the six ignored tests. Browser configuration APIs were mocked. GitHub CI remains unreported; these are local checks. No upstream publication, release merge, deployment or production configuration change was performed. Phone commitment, ordered mixed pipelines, reasoning masking, additional protocols/tools/Realtime, remote Buffered mutations and separate token-restoration integration remain open.

### Phone preparation before SG-18

The [phone contract](streaming-safeguards-phone.md) traces the actual bounded candidate regex and its whole-candidate dynamic-programming evaluator. It distinguishes consumed raw prefixes from returned number spans and recommends reusing the existing evaluator with a persistent raw cursor. Its UTF-8 width, raw-selection, oracle, scheduling and resource gates must pass before admission. At this preparation point, only the evaluator prerequisite below was implemented; the scanner and wire capability were still open. The SG-18 section records subsequent integration separately. This is not an accuracy change.


## S4 phone prerequisite — Shared resumable candidate evaluator

The unchanged candidate regex and whole-candidate evaluation were first extracted in [`f48ebe71`](https://github.com/luxms/agentgateway/commit/f48ebe71). The row-resumable refactor and its tests are in [`af981aa2`](https://github.com/luxms/agentgateway/commit/af981aa2). Complete recognition drains the same engine synchronously; no phone streaming admission, runtime scheduler, schema or UI capability is added by these commits.

Source-backed profiling changed the implementation plan: one complete phone candidate can be too expensive to treat as a single cooperative step. The [phone contract](streaming-safeguards-phone.md) records the optimized baseline and row measurements, methodology, cold-initialization caveat, memory accounting requirements and remaining integration seam. The evaluator now owns or borrows immutable candidate text, preserves the existing reverse-row DP and regional selection, and returns no result before completion. There is one algorithm for both complete evaluation and future resumable use.

### Phone prerequisite validation — 2026-12-31

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,021 passed, 0 failed, 7 ignored** across 19 standard harnesses; workspace benches/examples completed successfully |
| Gateway unit / integration harnesses | **3,087 / 481 passed**; includes eight new fixed phone contracts and four row-state tests |
| All-target Clippy with the repository's disallowed-method/field checks | Passed with no warnings, Rust 1.100.0 explicitly selected in PATH |
| Repository `cargo fmt --check` import configuration; `git diff --check` | Passed |
| Optimized source harness | **12 contract/state tests passed**; manual cost probe passed separately for all ten shapes |

The seventh ignored test is the deliberately manual observational cost probe; it was executed separately in the optimized source harness. All four phone source/test file hashes remained unchanged through final validation.

The optimized source harness verified eight fixed complete-recognizer oracles and four resumable-state tests. Fixed cases cover the consumed raw prefix, genuine start-of-input, all current Unicode space separators, maximum raw width, invalid raw-candidate consumption, established regional spans/scores, later-digit invalidation and an actual later-word DP result change. Resumable tests cover incomplete-result refusal, exact row completion, different caller grouping, borrowed/owned inputs and source lifetime/byte offsets. The probe executed all ten bounded shapes and 19,200 actual warmed row steps; no wall-clock threshold is part of the test suite.

Independent architect and test-engineer reviews found no publication blocker. Future admission must still enforce raw-candidate bounds and retained evaluator accounting, checked absolute offsets, a per-poll row yield including finish/DONE, and complete-source/Buffered/HTTP parity. Cold library initialization remains non-preemptible in this primitive. Phone still uses its existing window path where previously supported, and no incremental Phone Mask is newly admitted. The delivered-fix list remains SG-01–SG-17; this prerequisite is not presented as a fixed streaming phone issue.

UI and public schemas are unchanged; SG-17 UI results remain the latest UI evidence and were not rerun. PostgreSQL/Keycloak dependencies were not enabled; internal skips may exist beyond the ignored count. GitHub CI remains unreported. No upstream publication, release merge, deployment or production configuration change was performed.


## S4 increment — Whole-candidate phone streaming (SG-18)

SG-18 integrates the [phone contract](streaming-safeguards-phone.md) into the shared Chat engine for an exact singleton messages-scope `phoneNumber` Reject/Mask rule under explicit YAML `streaming: Enabled`. This uses the original raw regex, regional parser and whole-candidate DP; it changes streaming commitment and scheduling, not recognition accuracy. Engine/tests are in [`e2a23fca`](https://github.com/luxms/agentgateway/commit/e2a23fca), with UI admission/regressions in [`9a75fd0b`](https://github.com/luxms/agentgateway/commit/9a75fd0b).

A persistent raw cursor retains consumed prefixes and failed raw candidates across compaction. Real predecessor context prevents synthetic source-start matches. A conservative 1026-byte horizon bounds future raw-match influence; original-source edits are emitted only after the complete selected candidate's DP finishes. The shared scheduler drains one pending channel and yields after each actual row, including choice finish, DONE and EOF. It retains one active evaluator and boxes phone state so earlier detector channels do not inherit its inline size.

Aggregate retained source uses the existing operation budget `B`; one evaluator has a separate derived `MAX_PHONE_WORK_BYTES` logical allowance checked before allocation. UTF-8-aligned feeds take at most 4096 bytes and remaining source capacity. This avoids an arbitrary half-budget split that made large deltas consume evaluator capacity unnecessarily. The charge covers logical candidate/word/DP/result storage, not allocator capacity, parser internals or process RSS. Cold library initialization remains non-preemptible; one row is not a hard wall-clock bound.

### SG-18 local validation — 2026-12-31

The focused gate passed **31 unit tests and six actual HTTP tests**, with one deliberately ignored manual timing probe. Eight scanner tests cover exact spans and source commitment; eight guarded-body tests cover Buffered parity, wire partitions, real row counts, lifecycle and small-budget grouping. Six HTTP cases cover late continuation, progressive Mask and early Reject. The complete earlier recognizer remains an oracle, backed by fixed original-result contracts from the preparation commits.

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,043 passed, 0 failed, 7 ignored**, 19 standard harnesses; benches/examples completed successfully |
| Gateway unit / integration harnesses | **3,103 / 487 passed** |
| All-target Clippy with disallowed-method/field checks | Passed without warnings |
| Repository Rust formatting and `git diff --check` | Passed |
| UI lint, typecheck, schema generation and Biome | Passed; **53 unit tests** |
| Selected streaming/Buffered browser cases | **23 unique cases passed**: 22 in the initial group plus the remaining case on an unchanged retry |
| UI production build | Passed |

The initial browser run timed out waiting for the streaming editor in the existing tool-scope Buffered case. That same case passed unchanged on retry; the other 22 cases passed in the initial run. Final hashes for all 18 modified Rust/test/UI files matched those used by the full suite and lint checks. Rust 1.100.0 was explicitly selected in PATH.

The seventh ignored test remains the manual phone timing probe, executed separately during the prerequisite stage; its historical optimized measurements are not a new gateway performance benchmark. PostgreSQL/Keycloak dependencies were not enabled, and internal skips remain possible beyond the ignored count. Browser configuration APIs were mocked. GitHub CI remains unreported; these are local checks. No upstream publication, release merge, deployment or production configuration change was performed.

Initial compile/test runs caught test type errors, malformed choices-array fixtures and an overly strict no-output assertion. The final assertion permits only an exact original prefix ending before the first complete-recognizer match, preserving the sensitive-prefix invariant while allowing proven harmless text. No production behavior was changed to accommodate those fixture corrections.

The UI admits explicit/default singleton Phone Mask while retaining unsupported mixed-rule and Buffered-promotion regression cases. Phone Mask uses `<PHONE_NUMBER>` and is not reversible token restoration. Reject inspects content/refusal/simple reasoning channels independently; Mask supports only content/refusal and rejects nonempty reasoning. Other valid custom/mixed/Audit Enabled policies remain legacy windows outside this guarantee. Unsupported Mask combinations remain rejected; Buffered is never selected automatically.


## Reject-set planning before SG-19

Independent architecture review identified one messages-scope Regex guard containing several built-in **Reject** rules as the smallest next capability, initially proposed as SSN plus Canadian SIN. SG-19 implements the same proof across all five already-reviewed detectors. With one guard and no mutation, an accepted finding has the same configured rejection body and one guard outcome regardless of which rule finds it. Feed the same original field slices to the existing scanners and release only their minimum committed frontier. Sum retained scanner state under the existing operation budget; do not clone the body wrapper or multiply the allowed source retention by rule count.

Ordered Mask and multiple-guard policies need a separate design. Rules within a Mask guard inspect the previous replacement, and later guards inspect the preceding guard's mutated response. For example, SSN then Email masking of `123456789@example.com` produces `<SSN>@example.com`, while Email then SSN produces `<EMAIL_ADDRESS>`. A union of matches from original text cannot preserve those semantics. Multiple Reject guards also have ordered rejection-body and logging precedence: a later guard may find a match before an earlier guard reaches its verdict.

The first composition gate must compare both rule orders and duplicates with complete/Buffered evaluation; cover all delta and HTTP splits, real Unicode boundaries, independent channels, safe progress limited by the slowest scanner, exact unchanged wire, aggregate quotas, terminal errors/cancellation, and the original configured rejection/CEL body with one recorded outcome. Existing mixed Mask/Audit/custom/remote behavior stays outside the new guarantee. Later phone membership must retain one active workspace and one actual DP row per poll. No silent Buffered fallback is permitted.


## S4 increment — Composed built-in Reject rules (SG-19)

SG-19 is implemented in [`bf17ecf1`](https://github.com/luxms/agentgateway/commit/bf17ecf1), with UI guidance/regressions in [`d790198d`](https://github.com/luxms/agentgateway/commit/d790198d). It extends one messages Regex Reject guard to any nonempty combination of the five proven built-in detectors. A closed canonical set deduplicates rules; existing detector algorithms, the original guard/rejection body, one parser/queue/body and one logged guard outcome remain shared. Mask admission remains exactly one raw built-in rule, and separate response guards retain their ordered semantics outside this capability.

The [composition contract](streaming-safeguards-reject-sets.md) records synchronized source rounds, minimum commitment, aggregate source/transient-copy accounting and the single pending phone evaluator. A per-field scanner running all the way ahead was rejected during review because future retained text could make source exhaustion depend on provider delta grouping. The implemented bulk bound proves every skipped scalar affordable; near the bound, one scalar is evaluated under actual member budgets. Composite finite append and terminal allocation checks are explicit.

### SG-19 local validation — 2026-12-31

The focused gate passed **10 unit tests and eight integration cases**, including seven new actual HTTP cases. Unit/body checks cover all 31 detector subsets, rule order/duplicates, isolated positive witnesses, Buffered parity, minimum-frontier privacy, exact shared-buffer edges and phone yielding/cancellation. The HTTP fixture initially added a second policy beside an already configured email guard; it was corrected to install exactly one complete Reject-set policy before serving, preserving all original privacy/CEL assertions. UI lint and 53 unit tests, 24 selected browser cases and production build passed.

| Gate | Result |
| --- | --- |
| Repository default-member locked CI-profile tests/benches/examples | **5,060 passed, 0 failed, 7 ignored** across 19 standard harnesses; benches/examples completed successfully |
| Gateway unit / integration harnesses | **3,113 / 494 passed** |
| Focused Reject-set filter | **10 unit and eight integration cases passed**, including seven new HTTP cases |
| All-target Clippy with disallowed-method/field checks | Passed without warnings |
| Repository formatting / diff whitespace | Passed |
| UI lint, typecheck, schema generation, Biome / unit tests | Passed / **53 tests** |
| Selected streaming/Buffered browser cases | **24 passed** |
| UI production build | Passed |

The final browser run and production build ran sequentially because their build commands share the output directory. All 16 changed Rust/test/UI source hashes were frozen for final regression checks. One compile iteration corrected iteration over `Arc<Vec<RegexRule>>`; the source-backed resource fixture was adjusted to account for intermediate copies, retaining both success and real-exhaustion assertions. The two former unsupported built-in Reject planner cases now explicitly verify their expected capabilities, while custom/Audit/multiple-guard and Mask negative cases remain intact.

PostgreSQL/Keycloak dependencies were not enabled; tests can skip internally beyond the ignored count. Browser configuration APIs were mocked. GitHub CI remains unreported. No upstream publication, merge, deployment or production configuration change was performed. This closes the one-guard built-in Reject composition cell, not S2–S5 as a whole.

## Resource follow-up — Singleton SSN/SIN Reject (SG-20)

Before SG-20, `FiniteCommitState::append_reject` called `append_fixed`, which passed `usize::MAX` to context allocation, while the singleton caller did not clamp its feed to the supplied working allowance. Independent event/channel limits bounded this path, but source plus temporary copies could exceed `B`: at `B=2048`, 21 channels of 32 ASCII bytes retain 252 bytes; a subsequent 1900-byte field can allocate a 1912-byte context, totaling 2164. Serialized fixtures fit the event and retained-wire budgets (1439 and 1956 bytes, totaling 3395 below 8200).

SG-20 ([`116eb8a9`](https://github.com/luxms/agentgateway/commit/116eb8a9)) adapts singleton finite Reject feeds to the actual remaining context/tail allowance, with UTF-8-aligned portions that preserve feasible large-delta success. The fixed scanner independently checks its allowance before constructing append or finish contexts. The recognizer, source frontier, Mask rules, policy admission and public configuration are unchanged. This repairs component resource accounting; it is not a detector-accuracy change or a newly discovered sensitive-prefix release.

Four focused regressions passed locally: actual context and replacement-tail observations across the 21-channel reproducer, exact helper append/finish limits with no allocation or position change on failure, positive/negative recognition across the adaptive feed boundary, and cancellation with a provisional candidate held. The body observes every genuine channel finish. Valid singleton metadata bounds leave substantial finish headroom, so an exact finish-overflow assertion belongs at the production helper rather than an invented body fixture. These observations cover logical source/context/replacement bytes, not spare String capacity, parser internals or process RSS.

The instrumented old-path counterfactual restored the former singleton feed selection and unchecked append/finish contexts while retaining the same tests/observers. All four new tests failed: one allowed an over-budget helper append, and three observed a context exceeding the supplied working allowance. The fixed source was restored and verified against its recorded hashes before the full suite. This is executed regression evidence, not merely a source prediction.

### SG-20 local validation — 2026-12-31

| Gate | Result |
| --- | --- |
| Focused fixed-scanner resource regressions | **4 passed** |
| Instrumented old-path counterfactual | **All 4 failed as expected**; fixed source restored and hashes verified |
| Repository default-member tests/benches/examples | **5,064 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration harnesses | **3,117 / 494 passed** |
| Repository formatting / diff whitespace | Passed |
| All-target Clippy | Passed without warnings |

Commands use Rust 1.100.0 explicitly in `PATH` and the existing shared target directory:

```sh
cargo test --locked --profile ci -p agentgateway --lib singleton_fixed_reject
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
```

PostgreSQL/Keycloak dependencies were not enabled, and tests can skip internally beyond the ignored count. The manual phone timing probe remains ignored. No UI source changed; SG-19's UI results remain historical evidence, not new runs. Cargo's default members exclude `xtask` and fuzz packages. These are local gates; remote CI, production deployment and additional protocol coverage are separate claims.

## Ordered built-in masks — original plan (implemented by SG-22 below)

Sequential masks require transformed text: SSN then Email and Email then SSN produce different results for `123456789@example.com`. Original-source match union is not equivalent. The next proposed seam is a per-channel ordered stage pipeline reusing each existing `ChannelState` and the source-edit projector. Each stage passes only committed transformed pieces to the next, preserving original field ownership through replacements. Field-end barriers must survive empty/deleted fields but must never become lexical boundaries or detector EOF. Final-stage field output feeds the existing JSON/SSE writer.

Keep raw rule order and duplicates; later stages inspect marker text normally. Share text/state/metadata budgets across stages, run downstream-ready work before accepting more upstream text, and retain one pending phone workspace and row yield. Propagate semantic completion only after the preceding stage drains all text, edits and barriers. Multiple guards' rejection/logging precedence remains a separate task.

Acceptance must expose a known progress risk: a long email/card component can emit only one short marker, leaving a later fixed-horizon detector waiting for more transformed text while original events accumulate. Larger artificial delimiters or treating field barriers as EOF would conceal this defect. Test the real long-component case against Buffered and require useful bounded progress; detector-specific commitment of tails with no viable sensitive start may be needed. No pipeline implementation or broader coverage is claimed by SG-19.

### Ordered Mask prerequisite: real delimiters (SG-21)

The [delimiter contract](streaming-safeguards-delimiters.md) implements the narrow progress prerequisite identified during ordered-Mask design. Every existing built-in replacement ends in actual `>` text. SSN/SIN/Card perform normal recognition before committing through that real delimiter. Phone separates its raw-candidate cutoff from its privacy-release position, retaining a released `>` when it can prefix a future candidate. No marker bypass, synthetic delimiter, field-boundary-as-EOF or pattern change is introduced.

Card drain steps preserve per-pattern raw iterator selection before Luhn and consume at most the unchanged raw-candidate allowance. Pending context is owned once, charged while retained, and released before the shared scheduler starts another member. Finishing Card continues into later members, including Phone, before the channel is marked finished. Genuine retained-result, byte and output limits still fail explicitly; an avoidable input/EOF candidate burst is no longer a single-call quota failure.

The next stage remains the ordered per-channel Mask chain with real Chat integration. Preserve raw rule order and duplicates, transformed-text semantics and original field ownership. Extract the existing projector only with that real second consumer. Admission stays unchanged until all 25 ordered pairs, duplicate/three-stage rules, real long email/card components, empty/deleted-field barriers and actual HTTP progress pass. Add explicit mid-CardDrain cancellation before that more complex ownership path is admitted. Multiple guards remain a separate precedence task.

SG-21 is split into phone commitment/tests [`c134e60b`](https://github.com/luxms/agentgateway/commit/c134e60b) and finite/Card/shared scheduling/tests [`738a8e98`](https://github.com/luxms/agentgateway/commit/738a8e98). Both retain the previous public admission, schema and recognizer semantics. Independent architecture review found no source blocker.

### SG-21 local validation — 2026-12-31

| Gate | Result |
| --- | --- |
| Focused delimiter tests | **19 unit tests and 10 HTTP cases passed** (14 unit and 10 HTTP cases are new) |
| Repository default-member tests/benches/examples | **5,088 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration harnesses | **3,131 / 504 passed** |
| Repository formatting / diff whitespace | Passed |
| All-target Clippy | Passed without warnings |

The first focused run exposed incorrect new test assumptions, not a runtime change: the generic content collector rejects expected error events, retained Card operations occur before EOF too, and a finalized Phone Reject may return its error immediately. The corrected tests assert the exact error event/terminal EOF, all fresh/resumed byte peaks, and at most one actual Phone row per poll. The final focused and full gates passed on identical Rust sources.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast delimiter
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
```

Rust 1.100.0 was selected explicitly in `PATH`. All 11 changed Rust/test files matched the digests used for the focused/full gates. PostgreSQL/Keycloak dependencies were not enabled; some tests skip internally in addition to the seven ignored tests. The manual phone timing probe remains ignored. Cargo default members exclude `xtask` and fuzz packages. No UI changed; SG-19 UI checks remain historical evidence. These are local checks, not remote CI or deployment evidence.

The new lifecycle tests execute cancellation after the first actual Phone row following a Card drain; existing tests cancel unresolved retained Card candidates. Mid-CardDrain cancellation itself is source-reviewed through ordinary owned values and has not been directly executed. This explicit gap belongs in the next ordered-pipeline gate. The current evidence does not certify other API protocols, reversible email-token restoration, detector accuracy, process RSS or hard latency limits.


## S4 increment — Ordered built-in Mask rules (SG-22)

SG-22 is implemented in [`d3a6ad51`](https://github.com/luxms/agentgateway/commit/d3a6ad51), with UI admission and persistence regressions in [`8bb9519e`](https://github.com/luxms/agentgateway/commit/8bb9519e). One messages Regex Mask guard can contain any nonempty ordered sequence of the five reviewed built-ins. Raw order and duplicates survive compilation: each stage inspects the preceding stage's transformed text. `123456789@example.com` therefore becomes `<SSN>@example.com` under SSN then Email, and `<EMAIL_ADDRESS>` under the reverse order. This is one-way masking, not reversible tokenization.

The [ordered Mask contract](streaming-safeguards-ordered-masks.md) describes the implementation. It reuses the existing singleton scanners, one body/parser/scheduler and a source-edit projector shared by real singleton and pipeline consumers. Stage-local offsets and original field ownership remain separate. Field-end barriers carry ownership but never supply a lexical boundary or EOF. Actual marker delimiters from SG-21 permit progressive long Email/Card components through every downstream detector. Unchanged wire and singleton execution remain preserved.

All stages/channels share logical retained-text and record/edit budgets. Raw duplicate-stage metadata is checked before scanner-vector allocation. Newly copied queued slabs are at most 4096 bytes, so a global fragment-count bound also bounds pinned backing geometry; logical slice lengths are not a process-RSS measurement. Finite context/tail copy scopes are checked at their actual allocation sites. One pending Card/Phone operation and one actual Phone DP row per poll retain the existing cooperative scheduling contract.

Two review checks must not be overstated as reproduced old production defects. The Card reservation regression constrains a private projection allowance, verifies no owned-state mutation on deferral, then resumes under the original valid budget and compares with complete masking. It proves a helper transaction, not external reachability of that temporary allowance. Cached per-channel Phone-workspace deltas preserve accounting across release; current scheduler review did not establish a reachable old live-workspace overwrite. Tests distinguish pending targets from live candidate workspace.

The concrete guarded-body cancellation test does observe an actual pending Card drain before dropping the body. It verifies owner release and no invented verdict, closing the specific executed-coverage gap left by SG-21. Already-recorded Mask outcomes for previously released sanitized output remain legitimate. Malformed/duplicate/late-reasoning, cancellation and trailer cases have new chain fixtures. Oversized-input and upstream-error behavior retains existing shared-body regression coverage; it is not newly parameterized over every ordered chain.

### SG-22 local validation — 2026-12-31

| Gate | Result |
| --- | --- |
| Focused ordered Mask tests | **15 unit/body tests and 16 HTTP cases passed**, all 31 new |
| Repository default-member tests/benches/examples | **5,119 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration harnesses | **3,146 / 520 passed** |
| Repository formatting / diff whitespace | Passed |
| All-target Clippy | Passed without warnings |
| UI lint, typecheck, schema generation, Biome / unit tests | Passed / **53 tests** |
| Selected streaming/Buffered browser cases | **27 passed** |
| UI production build | Passed |

The new tests cover all 25 ordered detector pairs against complete/Buffered evaluation, order witnesses, duplicates and three stages, semantic cuts independently of HTTP partitions, per-choice content/refusal, empty/covered fields, actual pending-Card cancellation, observed logical resources, raw-stage allocation limits, and distinct budget failures. Six HTTP cases gate order/duplicate/three-stage output before provider completion. Ten more gate the first real marker from long Email/Card components through all five downstream detectors and continue beyond the working budget with one marker. UI tests preserve raw order/duplicates and explicit/default Mask while retaining meaningful custom/multiple-guard negatives.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast ordered_mask
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
# From ui/:
pnpm lint
CI=true pnpm test:e2e --grep 'streaming guardrail|streaming response guard editor|buffered inspection|global Enabled masks|response guard editor permits masks'
pnpm build
```

Rust 1.100.0 was selected explicitly. All 19 Rust/test and two UI source hashes matched the final tested versions. UI gates used Node 26.13.0 and pnpm 12.18.0; repository pins are Node 26.15.0 and pnpm 12.29.0, so these are not claims of pinned-toolchain CI validation. No lockfile/toolchain change was made. PostgreSQL/Keycloak dependencies were not enabled; tests can skip internally beyond the seven ignored tests. The manual Phone timing probe remains ignored, and Cargo default members exclude `xtask` and fuzz packages. Browser configuration APIs were mocked. Architect and independent test engineer found no scoped source/test blocker. These are local checks; remote CI and deployment are separate evidence.

Next work is multiple-response-guard ordering, rejection/logging precedence and its capability matrix, with custom/remote mutation, reasoning and native protocol coverage still separate. No automatic Buffered fallback is introduced. S2–S6 remain open; this increment does not publish upstream, merge a release branch or change production configuration.


## S4 increment — Configured priority across Reject guards (SG-23)

Complete/Buffered reference tests are isolated in [`18603b3b`](https://github.com/luxms/agentgateway/commit/18603b3b), runtime/admission/regressions in [`ba7fdd0f`](https://github.com/luxms/agentgateway/commit/ba7fdd0f), and UI guidance/persistence in [`60af8575`](https://github.com/luxms/agentgateway/commit/60af8575). Multiple messages-scope Regex Reject guards containing only the five reviewed built-ins now use committed inspection on streamed client Chat Completions. Existing singleton and ordered Mask execution stay separate. No schema, default or public streaming-mode change is introduced.

The [multiple-guard contract](streaming-safeguards-multiple-guards.md) explains the unavoidable priority dependency. If a later Email guard matches now and an earlier SSN guard matches later, the configured SSN rejection must win. A first-observed-window result cannot preserve complete evaluation. SG-23 uses one canonical set of at most five scanners per channel and a guard-priority map, while retaining raw configured guard order and duplicates for distinct outcomes.

A tentative later rejection suppresses client output and discards wire that will never be sent. It continues only the earlier detectors that can change the selected guard. Obsolete events and detector contexts retire one event or channel per scheduler step before further input; stable inactive slots preserve source offsets and pending finish continuations. The existing body, decoder, candidate budgets and Phone-row yield remain shared. This is bounded precedence scanning, not complete-response buffering. An endless provider can leave earlier negatives unresolved; existing optional timeouts and cancellation apply without a new implicit deadline.

The final result records exactly the visited configured prefix: earlier Allows then the selected Reject, or every Allow on valid complete success. Repeated Regex guards retain separate entries and metrics. Valid empty completion follows complete evaluation and records each guard's Allow; existing singleton empty-response behavior is unchanged. A tentative finding has no public verdict if inspection fails or the client cancels before settlement. `[DONE]` alone does not finalize a later candidate while the transport remains open: valid EOF settles it, whereas a subsequent read/parser error leaves no invented guard outcome. Provider trailers are discarded on rejection.

Raw guard metadata is checked at construction, including duplicate guards and empty responses. All scanner source remains within the existing shared budget; dead output is not retained for later replay. Discard offsets and retained-prefix bounds are checked. These are logical component limits, not RSS or a hard per-poll latency promise. Existing detector patterns and accuracy are unchanged.

### SG-23 local validation — 2026-12-31

| Gate | Result |
| --- | --- |
| New Rust coverage | **24 tests: 19 unit/body/admission/reference and five HTTP cases**, all passed |
| Focused `multi` gate | **147 passed, 0 failed** across the selected default-member harnesses |
| Corrected legacy admission assertion | **1 passed** in a separate focused check |
| Repository default-member tests/benches/examples | **5,143 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration harnesses | **3,165 / 525 passed** |
| Repository formatting / diff whitespace | Passed |
| All-target Clippy | Passed without warnings |
| UI lint, typecheck, schema generation, Biome / unit tests | Passed / **53 tests** |
| Selected streaming/Buffered browser cases | **28 passed** |
| UI production build | Passed |

Five reference tests invoke the actual complete and Buffered guard loop, checking whole-guard order, Mask/Audit interactions, field separation, rejection status/headers/CEL and per-guard metrics. They do not admit incremental mixed actions. Nine new body tests cover all five isolated positive detectors across guard rotations and duplicates, semantic/transport cuts, interleaved choice/content/refusal fields, raw metadata limits, over-buffer draining with observed retained high-water counts, cancellation and actual one-Phone-row-per-poll behavior. A Phone prefix survives pruning after a later Email finding. The final terminal test separately gates source EOF after DONE, read errors, malformed tails and trailers. Five admission/runtime/inheritance tests cover exact capability order and unsupported controls. Five actual HTTP cases verify delayed winner/CEL selection, long drains and progressive safe-prefix delivery.

The first full run found one stale negative planner assertion that expected two built-in Reject guards to remain Windowed. It now asserts the new capability and retains a mixed Reject/Audit negative control; the complete suite was rerun. One browser wording assertion was updated for the newly documented capability. Clippy's large-variant warning was resolved by boxing the singleton guard payload, then revalidated. No runtime test failure was observed in the new focused cases.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast multi
cargo test --locked --profile ci -p agentgateway --lib incremental_ssn_plan_selects_only_the_proven_response_cell
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
# From ui/:
pnpm lint
CI=true pnpm test:e2e --grep 'streaming guardrail|streaming response guard editor|buffered inspection|global Enabled masks|response guard editor permits masks'
pnpm build
```

Rust 1.100.0 was explicitly selected; all 14 Rust/test source digests matched final full/Clippy validation, and both UI files matched their final gates. UI used Node 26.13.0/pnpm 12.18.0 rather than repository pins 26.15.0/12.29.0; no lockfile/toolchain change was made. PostgreSQL/Keycloak dependencies were not enabled, and some tests skip internally beyond the seven ignored cases. The manual Phone timing probe remains ignored. Default Cargo members exclude `xtask` and fuzz packages. Browser configuration APIs were mocked. GitHub CI remains unreported; these are local checks.

No new explicit request-deadline-expiry test, reasoning-channel identity matrix or measured cleanup-channel-count-per-poll test was added here; those rely on existing shared-path coverage and source review. Actual Phone rows, retained component high-water bounds, tentative cancellation and post-DONE trailers/errors are newly exercised. Do not turn those distinct evidence scopes into a claim about every protocol or failure combination.

Next: multiple pure built-in Mask guards with one flattened, guard-tagged SG-22 pipeline and a central outcome ledger, followed by mixed Mask/Reject/Audit reachability. The design now retains factual partial Mask evidence on termination without inventing earlier Allows, using earliest original-event witnesses rather than first discovery order. None of that subsequent admission is enabled by SG-23. Remote/custom mutations, reasoning mutation, native protocols, separate email-token integration and detector accuracy remain open. No upstream publication, branch merge, deployment or production configuration change belongs to this increment.


## S4 increment — Separate pure built-in Mask guards (SG-24)

Commits: [3db64bc2](https://github.com/luxms/agentgateway/commit/3db64bc2) (runtime/tests), [9fe42a7f](https://github.com/luxms/agentgateway/commit/9fe42a7f) (UI).

Multiple messages-scope Regex guards using only built-in Mask rules now share the existing ordered pipeline on streamed client Chat Completions. Raw rule order, duplicates and guard boundaries are retained. Each stage inspects the preceding transformed text, without another transport wrapper, parser or detector implementation. Content/refusal only; nonempty reasoning and unsupported native Mask operations still fail explicitly. Mixed Mask/Reject/Audit policies remain outside this capability.

The [Mask guard contract](streaming-safeguards-mask-guards.md) describes the small evidence seam: guard-tagged stages report semantic hits and successfully committed projections to one O(guards) ledger. Each guard retains its minimum original-event witness, not the first effect discovered. A consecutive release watermark advances only after successful wire preparation. Valid completion records every configured outcome in order; error/cancellation records only factual prepared Masks, omitting unknown outcomes. Explicit terminal cleanup and a pinned drop hook flush before upstream and outer logging owners finalize. Existing singleton publication timing is unchanged.

Raw guard and per-channel stage metadata share a checked nominal budget, including empty responses. Existing shared text, fragment, edit, serialized-output and Phone workspace limits remain in force. These component limits are not process-RSS or hard per-poll latency guarantees. No public configuration field, default or implicit Buffered fallback is introduced. The [Buffered guide](streaming-safeguards-buffered.md#why-retain-buffered) explains why complete-response inspection remains an explicit option for generic regex rules.

### SG-24 local validation — 2026-12-31

| Gate | Result |
| --- | --- |
| Focused `mask_guard` gate / new Rust coverage | **35 passed, 0 failed**: 14 body, 16 HTTP and five policy/admission/runtime/inheritance tests |
| Final repository default-member tests/benches/examples | **5,178 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration harnesses | **3,184 / 541 passed** |
| Repository formatting / diff whitespace | Passed |
| All-target Clippy | Passed without warnings |
| UI lint, typecheck, schema generation, Biome / unit tests | Passed / **53 tests** |
| Selected streaming / Buffered browser cases | **28 + 3 passed**, 31 distinct cases |
| UI production build | Passed |

The new body suite compares all 25 ordered detector pairs split across guards with the actual complete guard evaluator over Buffered-collected content, including per-guard logs/metrics. Fixed expected outputs separately anchor order-sensitive cases. Duplicate/multi-rule/three-guard and default-Mask configurations, independent semantic/HTTP splits, Unicode, field barriers, interleaved choices, sparse partial outcomes, earliest-original-event witnesses, held/unprepared mutations, successful empty completion and raw metadata edges are exercised. Cancellation interrupts actual Card pending work and an actual Phone evaluator row; the latter preserves an earlier prepared Email mask. Inner-owner and outer managed-body observer destruction capture flushed logs. Six gated HTTP order cases and ten long Email/Card-to-each-detector cases prove progress before provider completion. Admission/runtime tests reject a changed guard boundary even when the flattened detector sequence is identical.

The first compile found one older reservation fixture destructuring the previous three-field projection result; it now accepts the added event-evidence field. An unused test import was removed. The first full run found four older assertions that multiple pure Mask guards must reject. They now accept the new capability while preserving mixed Mask/Reject or Mask/Audit negatives, scope/protocol restrictions and explicit Buffered promotion. The test engineer independently reviewed these changes; the entire suite was rerun. No runtime behavior change was needed after the focused gate.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast mask_guard
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
# From ui/; run browser builds and production build sequentially:
pnpm lint
pnpm test:e2e --grep 'streaming guardrail|streaming response guard|global Enabled masks|response guard editor permits masks'
CI=true pnpm test:e2e --grep 'buffered inspection'
pnpm build
```

Rust 1.100.0 was selected explicitly. All 14 Rust/test source digests matched final full-suite and Clippy validation; both UI files matched their completed gates. UI gates used Node 26.13.0/pnpm 12.18.0 rather than repository pins 26.15.0/12.29.0; no toolchain/lockfile change was made. PostgreSQL/Keycloak dependencies were not enabled, and tests can skip internally beyond the seven ignored cases. The manual Phone timing probe remains ignored. Default Cargo members exclude `xtask` and fuzz packages. Browser configuration APIs were mocked. These are local checks, not remote CI or deployment evidence.

No new explicit deadline-expiry, real access-log sink, additional-channel metadata-edge or RSS test is claimed. The actual body-observer Drop fixture covers the production ownership seam; allocation observer coverage is inherited from the shared pipeline tests. The existing telemetry schema lacks a configured guard index and partial-result flag, so sparse Regex entries cannot reconstruct omitted guard positions. The architect approved the scoped source and lifecycle contract; the test engineer approved the retained negative controls.

Next: mixed Mask/Reject/Audit reachability and outcome precedence. Remote/custom mutation, reasoning masks, tools/snapshots/native protocols, separate reversible-token integration and detector accuracy remain open. S2–S6 remain open. No upstream publication, branch merge, deployment or production configuration change belongs to this increment.


## S4 increment — Mixed built-in Mask, Reject and Audit (SG-25)

Commits: [02974757](https://github.com/luxms/agentgateway/commit/02974757) (reference tests), [9ddc26a6](https://github.com/luxms/agentgateway/commit/9ddc26a6) (runtime/tests), [2a40c597](https://github.com/luxms/agentgateway/commit/2a40c597) (UI).

> [!IMPORTANT]
> The scoped Chat/messages capability is locally validated below. S2–S6 remain open; no wider protocol or detector-accuracy guarantee is implied.

The existing tagged pipeline now represents each reviewed stage's action and configured guard index. Messages-scope sequences of the five built-ins can mix Mask, Reject and Audit; singleton and pure Audit policies use the same path. Pure Mask and pure Reject specializations retain admission precedence. No scanner, transport parser or body wrapper is duplicated.

The [mixed-guard contract](streaming-safeguards-mixed-guards.md) defines settlement, cleanup and partial telemetry. A candidate Reject immediately suppresses output; earlier guards continue until all preceding outcomes settle. The ledger publishes exactly the visited prefix. Positive Audit guards become identity stages globally, with bounded reconciliation and draining of old channel queues through the existing scheduler. Original active-field offsets and finish continuations remain intact. At most one Card/Phone workspace is active; actual Phone rows still yield.

On abort, only stable Audit findings and prepared Mask evidence before the first configured Reject become ordinary outcomes. Unknown Allows, provisional Rejects and speculative later Masks are omitted. Existing telemetry has no configured guard index or partial flag; no schema expansion is introduced. Any Mask retains content/refusal-only capability; probe-only sequences also inspect simple reasoning. Native protocols, tools/snapshots, custom/remote mutation, reversible-token integration and accuracy remain separate work. Buffered remains explicit.

### SG-25 validation

| Gate | Result |
| --- | --- |
| Focused `mixed_guard` gate | **45 passed, 0 failed**: all 44 new tests plus one existing case |
| New coverage | Five complete/Buffered references, 14 body tests, 18 HTTP cases, seven compiler/admission/runtime/inheritance tests |
| Final default-member tests/benches/examples | **5,222 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration | **3,210 / 559 passed** |
| All-target Clippy | Passed without warnings |
| Repository formatting / diff whitespace | Passed |
| UI lint/typecheck/schema/Biome / unit | Passed / **53 tests** |
| Selected streaming/Buffered browser cases | **38 passed** |
| UI production build | Passed |

The mixed body matrix compares all 25 detector pairs across seven action boundaries with the actual complete guard loop over Buffered-collected content. Anchored results independently check transformed views. Cases cover late prior Mask/Audit findings, earlier Reject priority, early settlement when all preceding outcomes are positive, abort reachability, Audit findings without prepared wire, prepared Mask witnesses, global Audit retirement across dormant channels, actual Phone row counts, actual pending Card/Phone cancellation, raw metadata edges, long suppression drains and valid EOF. Gated HTTP tests exercise configured CEL rejection context and progress before provider completion.

The first full run found one obsolete inheritance assertion rejecting Mask SSN plus Reject Email. It now checks the new ordered capability in both merge directions and retains a custom-regex Reject negative. Buffered promotion remains checked in both directions. The complete suite was rerun; no functional runtime correction was required after the focused gate. The independent test engineer reviewed this correction; the architect reviewed the final core and body without a blocker. Two Clippy style warnings were resolved by combining an event-retirement condition and using `pop_if` for dead-stage removal, clearing its pending marker before further stage access. Full tests and Clippy were rerun on that final source.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast mixed_guard
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
# From ui/:
pnpm lint
CI=true pnpm test:e2e --grep 'streaming guardrail|streaming response guard|buffered inspection|global Enabled masks|response guard editor permits masks'
pnpm build
```

All 16 changed Rust/test source digests matched the final full run and Clippy; both UI source digests matched their completed gates. Rust 1.100.0 was selected explicitly. UI gates used Node 26.13.0/pnpm 12.18.0 rather than repository pins 26.15.0/12.29.0; no lockfile/toolchain change was made. PostgreSQL/Keycloak dependencies were not enabled, and internal skips can occur beyond ignored cases. The manual Phone timing probe remains ignored; default members exclude `xtask` and fuzz packages. Browser APIs are mocked. No new real access-log sink, explicit deadline-expiry, RSS or hard latency measurement is claimed. Global cleanup ownership was source-reviewed; the new tests exercise dormant Audit cleanup and pending scanner cancellation, not every possible control-transition interleaving.

No upstream publication, branch merge, deployment or production configuration change belongs to this increment. Remaining work includes remote/custom guard mutation, reasoning mutation, tools/snapshots/native protocols, separate email-token integration and recognizer accuracy.


## S3 increment — Remote Buffered guards (SG-26) and Model Armor field correction (SG-27)

Commits: [cffeed19](https://github.com/luxms/agentgateway/commit/cffeed19) (isolated CSAM parser fix), [1f49beab](https://github.com/luxms/agentgateway/commit/1f49beab) (remote runtime/tests), [f8f5a2ec](https://github.com/luxms/agentgateway/commit/f8f5a2ec) (UI).

> [!IMPORTANT]
> This is locally validated support for explicit YAML `streaming: Buffered` on translated client Chat Completions/messages. It does not certify incremental remote inspection, native protocols or live cloud interoperability. S2–S6 remain open for their broader capability gates.

The four existing remote response kinds reuse the complete ordered guard loop. A small transport helper bounds request envelopes and replies, rejects duplicate/schema-invalid JSON and classifies concrete service failures for configured FailOpen. A private Buffered response adapter carries the original replay manifest; the shared function-pointer hook checks each applied mutation before Mask logging/metrics or another guard. Prospective aggregate text includes unchanged fields. Final replay retains its separate output limit and the entire operation shares the original absolute deadline.

Webhook retains its content-only positional contract and cannot add missing fields or change roles/count. Bedrock retains scoped-block anonymization and its existing mismatch rejection. Model Armor/Azure preserve known positive findings despite valid partial/skipped peers, while indeterminate negative results fail inspection. Model Armor does not acquire sanitized-text mutation. Azure response `analyzeText`/request-only `detectJailbreak` validation already existed and is preserved, not claimed as a newly fixed admission bypass. See the [remote contract](streaming-safeguards-remote-buffered.md).

SG-27 separately fixes the shared Model Armor schema: the documented `csamFilterFilterResult` field previously disappeared into an unrecognized field, losing a positive finding. Both the official spelling and legacy alias now preserve complete-response verdicts; the existing detail label stays unchanged. It is an existing-path fix, independently reviewable from the new Buffered support.

### SG-26/27 validation

| Gate | Result |
| --- | --- |
| Initial focused `buffered_remote` filter | **53 passed, 0 failed** before the four additional lifecycle/context tests |
| Final default-member tests/benches/examples | **5,280 passed, 0 failed, 7 ignored**, 19 standard harnesses |
| Gateway unit / integration | **3,260 / 567 passed** |
| New Rust coverage | **58 cases:** 41 provider-processing, eight HTTP, six helper, two admission, one separate SG-27 parser test |
| All-target Clippy | Passed without warnings on final source |
| Repository formatting / diff whitespace | Passed |
| UI lint/typecheck/schema/Biome / unit | Passed / **53 tests** |
| Selected streaming/Buffered browser cases | **42 passed** |
| UI production build | Passed |

Actual local services exercise all four remote kinds. Tests assert ordered local→remote→remote→local transformations, strict positional mappings, missing versus empty content, provider-specific positive/negative schemas, invalid remote replies under FailOpen, intermediate canonical bounds and per-hop headers/body timeout behavior. Added regressions prove cancellation during a later remote await retains only the validated prefix in owner logs and metrics, two calls consume one absolute HTTP deadline, noncontiguous choices retain original replay positions, and rejection CEL sees the original request header/model plus assembled response model and remote reason.

The first full run passed 5,276 tests. Four acceptance gaps were then filled; the complete suite passed 5,280. Clippy identified a redundant Bytes conversion, a complex callback signature and the expanded Azure helper argument count. The conversion was removed, the stateless callback became a named function pointer and the existing private Azure helper received a narrow lint allowance. Full tests and Clippy were rerun on the resulting source. The architect independently reviewed the core and cleanup without a blocker; the test engineer audited coverage and remaining gaps.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast buffered_remote
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
# From ui/:
pnpm lint
CI=true pnpm test:e2e --grep 'streaming guardrail|streaming response guard|buffered inspection|buffered remote inspection|global Enabled masks|response guard editor permits masks'
pnpm build
```

All 20 Rust/test file digests match the final full suite and Clippy, and both UI file digests match the completed UI gates. Rust 1.100.0 was selected explicitly. UI gates used Node 26.13.0/pnpm 12.18.0 rather than pins 26.15.0/12.29.0; no toolchain/lockfile edits were made. PostgreSQL/Keycloak dependencies were not enabled; internal skips can occur beyond ignored cases. Default members exclude `xtask` and fuzz packages; the manual Phone timing probe remains ignored. Browser configuration APIs are mocked. These are local checks, not GitHub CI evidence.

Transport partitions, trailers and final replay expansion retain inherited collector tests; Bedrock mismatch/signed restrictions retain existing complete evaluator and collector tests rather than new remote HTTP combinations. The new service fixtures do not separately exercise Bedrock's no-intervention route or local-auth construction failure. Strict bounds and service-error classification also have direct helper/source evidence; no live cloud credentials, real access-log sink, RSS ceiling or hard CPU-preemption guarantee is claimed. Original owner/log lifetime is checked at the production body seam, not through an external log backend.

Remaining work includes incremental custom/remote guards, reasoning mutation where unsupported, native protocols, tools/snapshots/Realtime, separate email-token restoration integration and recognizer accuracy. No upstream publication, branch merge, deployment or production configuration change belongs to this increment.


## S5 increment — Native Responses Buffered reference (SG-28) and real EOF (SG-29)

Isolated commits: [f8c75ec2](https://github.com/luxms/agentgateway/commit/f8c75ec2) (SG-29 collection/replay), [132938a5](https://github.com/luxms/agentgateway/commit/132938a5) (SSE metadata), [dfecb7a3](https://github.com/luxms/agentgateway/commit/dfecb7a3) (SG-28 runtime/tests), [e07d7c5f](https://github.com/luxms/agentgateway/commit/e07d7c5f) (UI).

> [!IMPORTANT]
> This delivers R1 of the [native Responses contract](streaming-safeguards-responses.md): complete native inspection under explicit YAML `streaming: Buffered`. Verified incremental native Responses (R2) remains required. No default, automatic fallback, Enabled admission or production configuration changes are included.

SG-29 separately corrects a defect in the optional Buffered collector introduced on this feature branch: a trailers frame was treated as EOF, hiding a possible later body error. The shared bounded collection/replay helper now retains valid trailers, waits for actual EOF, and rejects late errors, data or duplicate trailers before evaluation. It preserves the managed owner through the verdict. This is not an original upstream-base bug.

SG-28 uses an explicit client-format facade with concrete Chat and Responses adapters. It reuses the shared evaluator, remote transports, one absolute deadline and SSE framing. A native ledger binds original item/part identities, distinguishes fresh text from repeated snapshots, and checks every output-text/refusal/reasoning/summary copy. Valid completed and incomplete responses keep their original status; failed, contradictory or truncated streams never fabricate Allow. Changed fields rewrite all original copies, with one emission owner and empty later append deltas. Annotation/encryption restrictions are checked before ordinary native visitors can discard metadata. Webhook mutation must map to one existing mutable output-text part; unchanged multipart views remain no-ops.

Exact prospective Webhook aggregate accounting moved into each adapter because native joined separators are not semantic text. Replacement bytes across repeated snapshots are checked before cloning expanded strings; final escaped replay retains its own bound. Per-item/part BTreeMap ranges avoid repeated unrelated-channel scans. These are component bounds and source-order checks, not process-RSS or CPU-preemption measurements.

### SG-28/29 validation

| Gate | Final local result |
| --- | --- |
| Full default-member tests/benches/examples | **5,323 passed, 0 failed, 7 ignored**, 19 harnesses |
| Gateway unit / integration | **3,291 / 576 passed** |
| Added cases | 25 native runtime, eight native HTTP, four shared collector, two Chat owner, three SSE decoder, one additional unsupported-operation admission case |
| Formatting | Passed |
| All-target Clippy | Passed with warnings treated as errors |
| UI lint/typecheck/schema/Biome and unit tests | Passed; **53 unit tests** |
| Selected streaming/Buffered browser cases | **42 passed** |
| Production UI build | Passed |

The final 17 Rust and two UI source digests match the files used by the completed gates. The full suite was rerun after the tool lifecycle correction and regression additions, then again after narrow Clippy cleanup: boxed protocol enum payloads, grouped part coordinates and removal of a redundant test clone. Existing decoder/conversion golden tests also passed; opt-in header capture does not change default decoder wire behavior.

The focused initial run passed 199 cases after correcting a test-helper slice/Vec mismatch. The first full run passed 5,319 tests, with no failures and seven ignored. Final source review then found opaque tool lifecycle gaps: snapshot name/call identity changes and disappearance of an established item ID were accepted, while a progress snapshot containing a completed item was rejected. The correction keeps tool text outside message inspection, binds metadata under the existing budget and distinguishes semantic closure from the one explicit done event. Both admitted tool kinds gain preservation and invalid-lifecycle regressions. The final full run above includes those corrections.

Native runtime matrices compare all five built-ins and ordered actions against the actual complete native evaluator, with independent checks of every original wire copy. They cover four text kinds, completed/incomplete results, added/final-only/prefix snapshots, interleaved identities, Unicode and HTTP cuts, annotated/encrypted text, local Webhook mapping, exact wire limits and repeated-copy expansion. Eight actual HTTP cases verify pre-header withholding, Mask/Reject, incomplete reasons, missing terminal/deadline failure and the real Chat-to-Responses writer. Shared decoder tests cover metadata capture under BOM, line endings, multiline data, byte partitions and oversize recovery. SG-29 checks tail polling and owner/log/metric cleanup at both protocol runtime seams.

> [!NOTE]
> Native Bedrock/Model Armor/Azure request ordering, remote-await cancellation, multiple-remote deadlines and CEL context use inherited SG-26/shared-path evidence and source review; no new native cloud fixtures or live-cloud results are claimed. Exact native manifest/item/channel/copy cardinality edges, cross-slot ID reuse and all empty-ID combinations are not independently enumerated. Standalone annotation-added runtime behavior is source-reviewed; snapshot annotations are tested. No incremental native fairness or masking guarantee follows from this complete-response reference.

Rust 1.100.0 is explicitly selected. Node 26.13.0/pnpm 12.18.0 differ from repository pins; no lockfile/toolchain edits. PostgreSQL/Keycloak dependencies were not enabled; internal skips can occur beyond ignored cases. Default members exclude xtask/fuzz packages; browser configuration APIs are mocked. Current-head CI status is recorded separately on GitHub. No upstream publication, merge, deployment or production configuration changes were performed.

Remaining work: verified incremental native Responses reusing the ledger and shared detector infrastructure; wider protocol/tool/annotation/signed-field contracts; separate email-token restoration integration and detector accuracy. S2–S6 remain open for their broader gates.

## S5 increment — Native Responses incremental inspection (SG-31) and Enabled true EOF (SG-30)

> [!IMPORTANT]
> Local implementation, independent source review and the final full-suite validation passed. This is local evidence, not CI or deployment validation. S2–S6 remain open for their wider requirements.

Isolated commits: [3f7bf77c](https://github.com/luxms/agentgateway/commit/3f7bf77c) (SG-30), [3d23492e](https://github.com/luxms/agentgateway/commit/3d23492e) (managed error reporting), [37652a34](https://github.com/luxms/agentgateway/commit/37652a34) (SG-31 runtime/tests), [0c73e93e](https://github.com/luxms/agentgateway/commit/0c73e93e) (UI).

SG-30 corrects premature trailer termination in the shared Enabled wrapper introduced by SG-03 on this feature branch. It retains trailers until actual body EOF and rejects later errors/data/duplicate trailers. Existing safe prefixes stay delivered; terminal release and final guard outcomes require actual completion. This follow-up is distinct from SG-29, which already corrected the new optional Buffered collector.

SG-31 uses the existing shared scheduler, channel engines, ordered guard pipeline and managed-owner lifecycle. It moves the Buffered Responses ledger into a shared concrete module and adds a small native copy/history adapter. Only fresh semantic suffixes enter detection; every delta/done/part/item/terminal copy projects the same transformed history. All five built-ins and ordered Mask/Reject/Audit messages guards are selected explicitly for client Responses after provider translation. Chat retains its existing paths. Custom/remote incremental guards, tools and other native protocols gain no new guarantee.

Known immutable text converts Mask stages to effective Reject probes on that channel while retaining configured guard identities. Safe immutable text passes. Earlier native Mask guards remain unresolved when a later guard finds a rejection, since future immutable text can still select an earlier rejection. Late annotation/encryption after prepared changed output terminates before incompatible metadata or successful completion is released. Original and transformed semantic histories each have an aggregate B limit; safe wire output progresses and released copy descriptors retire, but native semantic text is not unbounded.

### Error-delivery correction found during validation

The initial native implementation emitted an SSE error and then returned a body Err. The actual HTTP test demonstrated that the error frame could be lost during transport abort. Native errors now end HTTP normally and use an opt-in managed-body reporter to notify existing error observers before forwarding the frame. This preserves failure telemetry without an invented guard verdict, timer or synthetic trailer. The reporter has a weak handle and first-error semantics; ownership follows existing transforms/replay, and callbacks occur outside its mailbox lock. Ordinary bodies and Chat transport-error handling retain their prior behavior.

The initial progress fixtures also searched raw JSON for a contiguous marker plus delimiter even when separate delta records contained them. The corrected tests reassemble semantic delta text, require actual marker progress while the provider is paused, and retain exact complete-output/copy assertions. A tiny-budget fixture now distinguishes pre-frame metadata admission failure from admitted native protocol errors. The old native-dispatch fixture now supplies valid final copies and keeps explicit legacy custom-regex controls.

### SG-30/31 validation

| Gate | Result |
| --- | --- |
| Default-member Rust tests/benches/examples | **5,375 passed, 0 failed, 7 ignored**, 19 harnesses |
| Gateway unit / integration | **3,321 / 591 passed**, 2 / 4 ignored |
| New Rust cases | **52**: 18 native runtime, 2 native pending-work lifecycle, 5 immutable pipeline, 4 true-EOF, 1 native admission, 13 native HTTP, 2 legacy HTTP controls, 7 managed-body reporter |
| Clippy | Passed with `-D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields` |
| Formatting | Passed with repository import/comment options |
| UI | Lint/typecheck/schema/Biome, **53 unit tests**, **42 selected browser cases**, production build passed |

The final full run includes both HTTP/1.1 and HTTP/2 error delivery, actual Card/Phone pending cancellation, late standalone annotations and encrypted reasoning, exact-wire immutable no-match controls, and separate original/transformed history exhaustion with exact error diagnostics after progressive output. Existing Chat, Buffered and translation regressions passed. The first full run found two obsolete expectations (ignoring post-trailer data and rejecting native Responses admission) and an HTTP/2 mock that only accepted HTTP/1. The narrow fixture corrections preserve their valid-path/negative controls; the complete suite was rerun. The gated provider now accepts both HTTP versions with the same release barrier.

Rust 1.100.0 was selected explicitly. All **26** changed Rust/test/UI source hashes matched the final Clippy, format and full-suite source. UI files also remained unchanged from their earlier completed gates. Node 26.13.0/pnpm 12.18.0 differ from repository pins; no lockfile/toolchain change was made. PostgreSQL/Keycloak and live provider integration were not enabled, and tests may skip internally beyond ignored cases. Default members exclude `xtask` and fuzz packages. Browser APIs are mocked. Logical component budgets do not establish RSS or hard per-poll latency bounds; no live-cloud or deployment result is claimed.

Local evidence: `/tmp/streaming-safeguards-r2-full-final.log`, `-clippy-final.log`, `-fmt-final.log`, `-source-digests-final.json`, `-ui-lint.log`, `-ui-browser.log`, and `-ui-build.log` under the same prefix. Final Rust commands used `CARGO_TARGET_DIR=/Users/deem0n/Documents/Projects/agentgateway/target` and the explicit Rust toolchain path:

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
```

The architect approved the shared native adapter, immutable-action/guard-priority contract and managed error-reporter ownership at source level. The independent test engineer authored and corrected the behavioral fixtures. These reviews complement the executed gates above; they do not replace them.

Remaining work retains the original scope: broader protocol/tool/annotation/signed-field contracts, separate reversible email-token restoration integration, detector accuracy and the remaining S2–S6 gates. No upstream publication, branch merge, deployment or production configuration change belongs to this increment.

## S5 increment — Native Messages Buffered reference (SG-32)

Delivered in [58cd604a](https://github.com/luxms/agentgateway/commit/58cd604a) (runtime/tests) and [4267789f](https://github.com/luxms/agentgateway/commit/4267789f) (UI), following the reviewed [Messages contract](streaming-safeguards-messages.md). Local gates completed on 31 December 2026. This does not enable verified incremental Messages or complete S2–S6.

The concrete Messages ledger and bounded adapter reuse the existing wire collector, SSE decoder, duplicate-key parser, ordered complete guard loop, deadline ownership and replay writer. New runtime dispatch consists of explicit Messages admission and one native variant in the Buffered facade. There is no new body wrapper, evaluator or lossy conversion through Chat. Native text/thinking blocks remain independent; sparse wire indices map to sorted canonical slots without rewriting the original indices.

Matching signed/annotated fields turn built-in Mask into the configured Reject; nonmatching immutable content stays intact while another block can be masked. Official singular citation deltas are handled directly instead of relying on the existing plural typed conversion field. The bounded webhook setter preflights every positional change before assignment: only existing mutable text blocks can change. Tools, thinking and opaque blocks cannot acquire manufactured text. Stop reasons, cumulative usage and native lifecycle are retained; resumption families and unsupported content shapes fail explicitly. This is a messages-scope operation, not generic JSON sanitization.

### SG-32 validation

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,403 passed, 0 failed, 7 ignored**, 19 default-member harnesses |
| Gateway unit / integration | **3,340 / 600 passed**, 2 / 4 ignored |
| Added Rust tests | **28**: 19 native runtime functions and nine HTTP cases; existing admission tests updated for the newly supported format |
| Clippy | Passed with `--locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields` |
| Formatting | Passed with `imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true` |
| UI | Lint/typecheck/schema/Biome, **53 unit tests**, **two relevant browser cases**, production build passed |

Runtime cases cover all five built-ins across text/thinking and Mask/Reject/Audit against the native complete evaluator, ordered overlapping rules, original nonempty strings, semantic/transport boundaries, sparse/interleaved blocks, exact no-op wire, signatures/citations, opaque tool JSON, strict lifecycle and limits, cumulative usage, local webhooks, terminal tails, cancellation and owner/log cleanup. An explicit two-block webhook regression proves atomic refusal before the next guard. Another control proves immutable nonmatching text does not block unrelated masking. The empty-thinking webhook case proves remote verdict handling only; it explicitly asserts that the webhook does not receive hidden thinking text.

HTTP cases prove delayed headers, configured rejection/CEL context, missing-terminal and absolute-deadline failure, real Chat/Responses-to-Messages conversion, and native Anthropic/Vertex processing with local mock endpoints. The Vertex case explicitly enables canonical path generation and asserts the recorded `streamRawPredict` path. Bedrock coverage exercises the actual binary response converter and native collector/evaluator; it is not authenticated HTTP provider coverage. No paid provider calls or live-cloud interoperability result is claimed.

The first targeted run found two fixture errors: independent Bedrock conversions generate different IDs, and a synthetic Responses stream omitted required typed-event fields. The corrected controls assert each stream's ID and exact no-op replay, compare the other canonical fields, and validate the reused Responses transcript through the actual typed converter schema. The first full run found an obsolete unsupported-Messages expectation and a host-override fixture that preserved the incoming path. The deadline test now verifies predispatch refusal for all three supported protocols, and the Vertex fixture exercises the canonical provider path. All final tests were rerun after these corrections and the immutable coexistence control.

The architect approved the source and final test followups independently; the test engineer authored the native/HTTP fixtures. All **13** changed Rust/test/UI source digests match the final gates; UI files also match their completed checks. Evidence files use `/tmp/streaming-safeguards-m1-`: `full-final.log`, `clippy.log`, `fmt.log`, `source-digests-final.json`, `final-results.json`, `ui-lint-final.log`, `ui-browser-final.log`, `ui-build.log`. Earlier failing runs remain as `first.log` and `full-first.log`.

> [!NOTE]
> Rust 1.100.0 was selected explicitly. Node 26.13.0/pnpm 12.18.0 differ from repository pins; no lockfile/toolchain changes. PostgreSQL/Keycloak and live-provider checks were not enabled, and internal dependency skips can exceed the seven ignored cases. Default members exclude xtask/fuzz; browser APIs are mocked. Native cloud guard transports inherit shared-path evidence rather than new live service tests. Exact block/copy cardinality limits are source-reviewed, not independently exhaustively enumerated. Logical storage bounds do not establish RSS or hard CPU-preemption limits. GitHub CI is reported separately from these local results.

At the M1 checkpoint, M2 remained the next delivery. Its incremental retention, event-owned text and shared committed scheduler are now delivered as SG-33 below. Gemini/Vertex-Gemini, decoded tool JSON scopes, Realtime request mutation/terminal copies, separate token-restoration helper integration and recognizer accuracy remain open. No main/dranik merge, upstream publication, deployment or production configuration change occurred.

## Native Messages incremental inspection — SG-33

Delivered in [877beaf6](https://github.com/luxms/agentgateway/commit/877beaf6) (runtime/tests) and [f111e7d0](https://github.com/luxms/agentgateway/commit/f111e7d0) (UI). The [Messages contract](streaming-safeguards-messages.md) now covers both explicit Buffered and verified Enabled messages-scope inspection. This completes M2, not the broader S2–S6 objective.

The same native ledger now has an incremental retention policy: original text remains in pending events; metadata placeholders and checked lifetime offsets replace whole-response accumulation. Block stops explicitly finish their detector channel. A small native adapter tracks changed channels and feeds the existing committed inspector, ordered pipeline and body scheduler. Known immutable Mask matches preserve configured rejection priority; late signatures/citations after changed text fail before their metadata or a success terminal is released. Native errors remain deliverable through the shared semantic-error reporter and clean HTTP EOF. Buffered behavior and explicit selection are preserved.

New regression evidence comprises **31 tests/cases**: 11 provider-processing runtime functions, two actual pending Card/Phone lifecycle tests, three ledger retention/overflow/budget tests, and 15 HTTP cases. They cover every admitted detector/action across text and thinking, semantic and Unicode transport cuts, sparse block isolation, explicit block-stop flushing, ordered guard precedence, known/late immutable metadata, >B lifetime output with real repeated masks, invalid terminal metadata after safe output, source-tail failures and owner outcomes. Native Anthropic/Vertex routes and Chat/Responses conversions run through actual local HTTP; late error delivery is checked on HTTP/1.1 and HTTP/2. Bedrock evidence uses the real binary conversion fixture at the provider-response boundary, not an authenticated cloud exchange or early-progress provider test.

Final local gates:

- Default-member Rust tests/benches/examples: **5,434 passed, 0 failed, 7 ignored**, 19 harnesses; gateway unit/integration **3,356 / 615** (2/4 ignored).
- Warnings-denied Clippy, including disallowed methods/fields; repository formatter and diff whitespace checks: passed.
- UI lint/type/schema/Biome and 53 unit tests, two focused browser cases and production build: passed.
- Independent architecture/source/test review: approved. Final source identities were checked against the gate snapshot.

The first full run found seven historical admission expectations treating Messages as Windowed or unsupported Mask. They were corrected to assert the exact Messages sequence plan; unsupported Gemini/Realtime/Detect, Chat specialization, nonstreaming and custom-policy controls remain. Runtime behavior was not weakened to satisfy those tests.

Environment limits remain: default members exclude xtask/fuzz; optional PostgreSQL/Keycloak/live-provider prerequisites were not enabled and some tests return early without them. Browser tests use mocked configuration APIs. Budgets prove documented retained components and cooperative work, not a hard RSS/CPU ceiling. GitHub CI and deployment are separate evidence. Native tool inputs, redacted thinking and citation contents remain outside messages inspection; Gemini/Vertex-Gemini, decoded tool JSON scopes, Realtime lifecycle, separate token-restoration integration and recognizer accuracy remain open.

## Native GenerateContent Buffered inspection — SG-34

Delivered in [321182d9](https://github.com/luxms/agentgateway/commit/321182d9) (runtime/tests) and [4083cb8e](https://github.com/luxms/agentgateway/commit/4083cb8e) (UI). The [GenerateContent contract](streaming-safeguards-generate-content.md) defines this G1 explicit YAML `streaming: Buffered` cell. G2 was pending at this G1 checkpoint and is delivered separately below as SG-36; this does not complete S5.

The native adapter uses the existing bounded collector, strict JSON/SSE parsing, complete ordered guard evaluator, deadline and replay helpers. Candidate identity follows the resolved proto index; adjacent same-kind text fragments form exact semantic runs across chunks without invented separators. A signature is metadata rather than a detection boundary. Raw signed/opaque parts remain separate and unchanged, while signed or attributed runs cannot be mutated. Usage counters accumulate by replacement, finish markers do not terminate inspection, and actual EOF is required before headers are released. Webhook changes map only to one original mutable visible run per changed candidate and are validated atomically before the next guard.

New evidence comprises **27 tests/cases**: 13 native runtime functions and 14 HTTP cases. Tests use an independently authored complete-run oracle for all five detectors and Mask/Reject/Audit, semantic and Unicode transport partitions, interleaved/default candidate identity, signed/unsigned boundaries, empty signed fragments, late attribution, post-finish content/usage and provider outcomes. They also cover actual remote mutation observed by the next guard, unchanged thought/tool payloads, separate escaped canonical/wire budgets, malformed input, source-tail errors, owner cleanup and cancellation. Local native Gemini/Vertex HTTP checks prove exact provider URI/model/query, CEL rejection, pre-header inspection, both SSE and JSON-array clients, missing-timeout preflight with zero provider calls, and the original absolute deadline.

Separately, [SG-35 (8d9948e8)](https://github.com/luxms/agentgateway/commit/8d9948e8) repairs pre-existing unchecked Gemini usage arithmetic. The initial G1 gate passed 10 runtime and all 14 HTTP cases but its overflow case panicked in the native usage logger before guarded validation. Saturating telemetry sums and lazy total fallback match existing native adapters; valid counts and supplied totals are unchanged. Two direct usage tests cover normal/default counts, exact limits, both overflow forms and an explicit total with an overflowing unused fallback. G1 separately verifies that both overflowing protected inputs still fail without Allow.

Final local gates:

- Default-member Rust tests/benches/examples: **5,463 passed, 0 failed, 7 ignored**, 19 harnesses.
- Warnings-denied Clippy, including disallowed methods/fields; repository formatter and diff whitespace checks: passed.
- UI lint/typecheck/schema/Biome, **53 unit tests**, **one focused browser case**, and production build: passed.
- Independent architecture/source/test review: approved. Source identities were checked against the final gate snapshot.

Environment limits remain: default members exclude xtask/fuzz; optional PostgreSQL/Keycloak/live-provider prerequisites were not enabled and internal skips can exceed the reported ignored count. Native provider tests use local mocks; browser configuration APIs are mocked. Rust 1.100.0 was selected explicitly; existing Node/pnpm versions differ from repository pins, without lockfile changes. These are local gates, not GitHub CI or deployment evidence.

Known opaque tool/code/media parts are preserved outside messages inspection. Transcript-bearing media, continuation protocols and unrepresented aliases fail explicitly. Annotation contents are not generically scanned. At this G1 checkpoint incremental Gemini remained open; SG-36 below delivers it. Decoded tool scopes, Realtime, separate token-restoration integration and recognizer accuracy remain open. Buffered stays explicit and there is no automatic mode fallback.

## SG-36 native GenerateContent incremental inspection

Delivered in [c4d08a3f](https://github.com/luxms/agentgateway/commit/c4d08a3f) (runtime/tests) and [aaa97960](https://github.com/luxms/agentgateway/commit/aaa97960) (UI). The [native contract](streaming-safeguards-generate-content.md#sg-36-implementation-and-evidence) records the exact admitted cell: existing ordered built-in Mask/Reject/Audit messages guards over visible/thought runs, native Gemini/Vertex SSE and streamed JSON arrays. This reuses the committed scheduler and detector pipeline; there is no second recognizer, whole-response text archive or automatic Buffered fallback.

The shared scheduler now reserves repeated same-run offsets, defers each Gemini input-owner registration, processes real run boundaries in order within an event, and finishes at true EOF without consuming an event slot. Known immutable text preserves configured rejection precedence; newly incompatible metadata after changed output causes a native error before that metadata is released. Existing Chat/Responses/Messages controls remain in the full suite.

New regression coverage totals **38 tests/cases**: ten native runtime functions, two actual pending Card/Phone lifecycle tests, five ledger retention/offset/metadata/lifetime-quota tests, one pure-EOF full-event-quota invariant, and twenty local HTTP cases. Authored complete-run oracles and Buffered comparisons cover all five detectors/actions, semantic/transport cuts, multiple same-event fragments, independent candidate/kind identity, long progressive output beyond B, finishReason versus true EOF, signatures, late attribution, guard precedence and factual cancellation outcomes. The constrained same-event success test is not an executed old-scheduler counterfactual.

The first focused run passed all 37 matching gateway-unit tests and 189 native-type tests, plus 30 HTTP cases; four new HTTP CEL assertions incorrectly expected completed `responseModel` in the initial streaming context. The tests now assert request/header/guard context and explicitly check that responseModel is absent. Existing G1 complete-context tests are unchanged. No runtime context was fabricated to satisfy those assertions. An unused test import was removed, and the first Clippy run identified two unnecessary test vectors; both now use arrays. The final warnings-denied gate passed.

Final local gates:

- Default-member Rust tests/benches/examples: **5,501 passed, 0 failed, 7 ignored**, 19 harnesses.
- Warnings-denied Clippy with disallowed methods/fields, repository formatter and diff whitespace checks: passed.
- UI lint/typecheck/schema/Biome, **53 unit tests**, **three focused browser cases**, production build: passed.
- Independent architecture and test review found no remaining scoped blocker; all **17 changed Rust/test/UI source hashes** match the final gate snapshot.

Rust 1.100.0 was selected explicitly. Node 26.13.0/pnpm 12.18.0 differ from repository pins without toolchain/lockfile changes. Default-member tests exclude xtask/fuzz; PostgreSQL/Keycloak/live-provider prerequisites were not enabled, and internal early returns can exceed the reported ignored count. Native provider tests use local mocks; browser configuration APIs are mocked. These are local results, not GitHub CI, live-provider, RSS or hard CPU-preemption guarantees.

Tools, transcript/continuation capabilities, Realtime, separate email-token restoration integration and recognizer accuracy remain open. S2–S6 are not complete. No upstream publication, main/dranik merge, deployment or production configuration change is part of this stage.

## SG-37 — Explicit Buffered Chat tool arguments

Delivered in [bbf10c00](https://github.com/luxms/agentgateway/commit/bbf10c000b055bb2d672ab7851d2236a00e9ee35) (runtime/tests) and [c22e2f8a](https://github.com/luxms/agentgateway/commit/c22e2f8a3fea8a86cec257b93be8b881a10914d8) (UI/schema). The [decoded argument contract](streaming-safeguards-chat-tools.md) defines this T1 cell. T2 incremental tool inspection remains required; it cannot use a parseable argument prefix as a completion boundary.

Local Regex/built-in response guards can select YAML `scope: [toolInput]` or `[messages, toolInput]` under explicit YAML `streaming: Buffered` for client Chat Completions. The strict `(choice.index, tool.index)` ledger assembles one JSON value per function call, then exposes decoded string values to the existing ordered guard loop. Keys, nonstrings, function names and IDs are excluded. Messages-only remote guards can coexist without gaining ToolInput coverage. Other native streaming client formats, Enabled ToolInput and remote ToolInput reject explicitly; nonstreaming and Disabled behavior remains unchanged.

Masking rewrites only changed string-value tokens in the original argument bytes, preserving numeric lexemes, keys and whitespace. This avoids whole-tree `Value` reserialization rounding a sibling number beyond u64 or a long decimal. Known signed calls remain immutable, including the existing Gemini signature encoding in converted Chat IDs; known signature aliases in unsupported metadata locations fail. Argument fields named `signature` are ordinary data. The complete stream must reach validated lifecycle completion and actual EOF before headers, guard success or replay.

Tool-enabled canonical staging uses checked `2B` before replacing stale original arguments, then enforces final `B`; otherwise a prior tool shrink followed by message growth can spuriously fail. Messages-only staging/fast paths are unchanged. Bounds cover aggregate arguments/decoded text, nodes, identities, source token spans, escaping and replay; this is not a hard process-memory or CPU-preemption guarantee. Captured provider tool content is not claimed sanitized by the inspection sidecar.

### Local validation — 2026-12-31

- Focused `tool` gate: **360 passed, 0 failed** across the selected default-member harnesses, including all **42 added tests/cases**.
- Final default-member Rust tests/benches/examples: **5,543 passed, 0 failed, 7 ignored**, 19 harnesses.
- New coverage: eight direct ledger tests, four Buffered adapter tests, twelve runtime functions, fourteen HTTP cases and four policy/planner/model/signature-helper tests.
- Warnings-denied Clippy with disallowed methods/fields, repository formatter and diff whitespace checks passed.
- Schema generation, UI lint/typecheck/Biome, **53 UI unit tests, seven focused browser cases**, and production build passed. All **18 changed source/test/schema/UI hashes** match the final gate snapshot.

The first full gate found two old configuration expectations: blanket Buffered ToolInput rejection and the old scope error text. They were corrected to assert local ToolInput admission, ToolOutput/remote ToolInput rejection, and unchanged Enabled restrictions. The complete gate was rerun; no production code was relaxed to satisfy those assertions.

Commands used Rust 1.100.0 explicitly with the shared target directory:

```sh
cargo run --locked --profile ci -p xtask -- schema
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast tool
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
git diff --check
# From ui/
pnpm lint
CI=1 pnpm test:e2e --grep 'buffered inspection|buffered Chat tool scope|global Enabled masks respect' --workers=2
pnpm build
```

Node 26.13.0/pnpm 12.18.0 differ from repository pins; no toolchain/lockfile change. Default-member tests exclude xtask/fuzz; PostgreSQL/Keycloak/live-provider prerequisites were not enabled, so internal early returns can exceed the reported ignored count. Native Chat and actual Messages-provider-to-Chat conversion are exercised with local providers. Signature-ID unit coverage is not a live Gemini tool-route claim. Browser configuration APIs are mocked. These are local results, not GitHub CI or deployment evidence.

T2 incremental tools, other native tool protocols, Realtime, transcript/continuation support, separate email-token restoration integration and recognizer accuracy remain open. No upstream publication, main/dranik merge, deployment or production configuration change belongs to this stage.

## SG-38 — Enabled Chat ToolInput-only built-in sequences

Delivered in [f85f046b](https://github.com/luxms/agentgateway/commit/f85f046be67928069d21fe78118f51ad3f326d20) (shared decoded arguments, incremental jobs, runtime/tests) and [30775947](https://github.com/luxms/agentgateway/commit/30775947eba8b907207f838a2dab8478a8946e6c) (UI/schema). This T2a stage extends the admitted capability; it is not a claim that upstream previously promised this ToolInput contract. The [tool contract](streaming-safeguards-chat-tools.md#t2a-toolinput-only-enabled-inspection) defines limits and the still-required T2b mixed-scope follow-up.

Explicit YAML `streaming: Enabled` admits client Chat Completions when every response guard selects only YAML `scope: [toolInput]` and uses only rules from the five reviewed built-ins. Mask/Reject/Audit, raw rule order/duplicates and original guard ordinals reuse the shared sequence engine. Mixed messages/tool lists, custom regex, remote ToolInput and other client tool protocols remain explicit unsupported cells; general local regex remains available in Buffered. Nonstreaming, Disabled and messages-only execution retain their existing paths.

Chat has no per-tool done event. Argument bytes wait until their enclosing choice finishes; no-finish DONE streams wait for actual validated EOF. Metadata-only tool starts and safe earlier message events can progress. An unfinished call holds later ordered wire, including other choices. Each sealed JSON value exposes independent decoded string leaves to the existing Text/Finish/pending Card/Phone work. Temporary leaf channels and completed argument payloads retire; the configured guard ledger and bounded identity tombstones survive. A response may exceed B cumulatively while its live component limits fit. This is complete-tool-value inspection within a live stream, not arbitrary partial-JSON scanning.

The shared T1/T2 decoded-argument representation retains original bytes and flat string-value/token records. It preserves keys, whitespace, exact numeric lexemes and known signed metadata. No synthetic wire events, second transport scheduler or second evaluator are introduced. A Mask match on a later signed call can still reject at an earlier configured guard, so ToolInput uses native-style settlement rather than the older messages-only Chat shortcut. Mask evidence uses the earliest original argument event and becomes prepared only after whole-call reconstruction and dependency settlement.

Projection preflights every destination/dependency for changed and no-op calls. Exact JSON-string size deltas validate each final event and the final aggregate before any mutation; later fragment deletions can fund coalescing into the first fragment. It then moves the prepared string into the original destination. The projector tests use real admitted destinations and explicitly constrained private quotas/corrupt dependencies; they are invariant evidence, not claimed external exploit reproductions.

Original arguments, original/current decoded leaves, scanner scratch, one Phone workspace, retained wire/event JSON and identity metadata have distinct documented component bounds. Untouched leaves reduce decoded-output allowance, not scanner workspace. The new two-500-byte-leaf/B1024 regression produced an inspection failure with the incorrect coupled workspace cap and passes with independent scanner/output accounting. Intermediate pipeline storage remains separately bounded; there is no total-RSS=B or hard CPU-preemption promise.

Configured rejection and inspection failure deliver the Chat error envelope with clean HTTP EOF; the managed body's semantic-error reporter preserves failure observation. No successful DONE follows a failure. Actual H1/H2 tests cover delivery after a safe prefix. Provider-content logs are not claimed sanitized by the decoded sidecar.

### Local validation — 2026-12-31

- Final default-member Rust tests/benches/examples: **5,581 passed, 0 failed, 7 ignored**, 19 harnesses; **38 added tests/cases** relative to SG-37.
- Added coverage: thirteen runtime functions (including 33 all-root/action subcases), two actual pending Card/Phone lifecycle tests, ten HTTP cases, eight adapter tests, one full-event-quota EOF test, two atomic projector tests and two capability/planner tests.
- Warnings-denied Clippy, repository formatting and whitespace checks passed. Schema generation, UI lint/typecheck/Biome, **53 unit tests, ten focused browser cases**, production build passed. Final source/test/schema/UI hashes match the gate snapshot.

The initial focused gate exposed two fixture assumptions: the wrong email marker spelling and an assertion that harmless converted tool identity metadata could not precede arguments. These were corrected without permitting argument bytes to escape. A second focused gate reproduced the new workspace-bound bug; all other selected runtime/HTTP cases passed. Final gates include both corrections, independent workspace accounting, atomic projection preflight and all-root coverage.

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast chat_tool
cargo run --locked --profile ci -p xtask -- schema
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
git diff --check
# From ui/
pnpm lint
CI=1 pnpm test:e2e --grep 'buffered inspection|buffered Chat tool scope|Enabled Chat tool-only|global Enabled masks respect' --workers=2
pnpm build
```

Rust 1.100.0 selected explicitly; Node 26.13.0/pnpm 12.18.0 differ from repository pins without toolchain/lockfile changes. Default members exclude xtask/fuzz; PostgreSQL/Keycloak/live-provider prerequisites were not enabled, so internal skips can exceed ignored cases. HTTP providers and browser configuration APIs are mocked. Native Chat and actual Messages-provider-to-Chat conversion are exercised; other provider tool routes and live cloud compatibility are not inferred. These are local results, not GitHub CI or deployment evidence.

At the SG-38 checkpoint, remaining work included T2b mixed-scope composition, other native tools, Realtime, transcript/continuation support, separate email-token restoration integration and recognizer accuracy. SG-39 below delivers T2b; the broader work remains open. No upstream publication, main/dranik merge, deployment or production configuration change belongs to this stage.

## SG-39 — Combined Chat message and tool guard scopes

Delivered in [8be402d5](https://github.com/luxms/agentgateway/commit/8be402d5f57ba533b8a4bba98a2160a35f99616f) (runtime/tests) and [2dd7d9fd](https://github.com/luxms/agentgateway/commit/2dd7d9fd484da6a10d00da8a2620ef7e94581697) (UI/schema). This T2b stage extends SG-38's previously admitted ToolInput-only cell; it is not an upstream-base vulnerability claim. The [scoped tool contract](streaming-safeguards-chat-tools.md#t2b-mixed-messages-and-toolinput-scopes) defines the capability and remaining protocol work.

Explicit YAML `streaming: Enabled` now admits local built-in Chat response guards selecting `scope: [messages]`, `[toolInput]`, or `[messages, toolInput]` in one effective list. A scoped route requires at least one ToolInput attachment; messages-only routes retain their existing specialization. All five reviewed detectors, Mask/Reject/Audit, duplicate raw rules and original configured guard ordinals remain meaningful. Duplicate scope entries are membership, not duplicate executions. Custom regex and remote ToolInput retain their previous boundaries; Buffered stays explicit without fallback.

Two bounded cached stage selections feed the existing pipeline and one central outcome ledger. No second evaluator or transport scheduler is introduced. Scope membership participates in capability equality, so a plan for different scopes cannot authorize runtime execution. Missing category stages pass that category unchanged without inventing an Allow. Reasoning admission depends on message-scoped Mask, not a ToolInput Mask elsewhere in the list; existing unsupported reasoning/signature shapes remain rejected.

Rejection can prune every stage in one category while an earlier guard in another category is unresolved. The shared pipeline now has an explicit discard-only empty state after cutoff: bounded UTF-8 input advances checked original offsets without source/output/effect allocation. Initial empty lists remain invalid. Pending Card/Phone work and owner records retire through existing cleanup. Configured priority remains response-wide, including a later signed tool promoting an earlier Mask to Reject.

Message and tool dependencies share each original event. Closed-choice message channels finish cooperatively before tool leaf work; no hidden second scheduler is added. Coalescing tool arguments before message projection can temporarily retain the original message beside final tool values. Only events with pending message fields receive checked 2B intermediate canonical staging; tool-only events and final projected events retain B, aggregate retained JSON and prepared-wire bounds are unchanged. This avoids rejecting a response whose two final projections fit. Descriptor caches are charged by checked descriptor/scope sizes plus bounded Arc headers, separately from full scanner stages; the prior all-five-rule tool-only B1024 configuration remains accepted.

### Local validation — 2026-12-31

- Final default-member Rust tests/benches/examples: **5,608 passed, 0 failed, 7 ignored**, 19 harnesses; **27 added tests/cases** relative to SG-38.
- Twelve new runtime functions, one actual pending-work body function, eight HTTP cases, and six direct cutoff tests. Existing policy/planner controls now distinguish supported mixed built-ins from unsupported custom/remote scopes.
- Authored complete-response oracles plus actual Buffered comparisons cover order and mutation visibility. Whole/bytewise transport, sparse interleaved choices, multiple calls sharing an event, opposite finish order, signed later-tool precedence, out-of-scope controls, reasoning and cancellation are exercised.
- The combined-overlay case explicitly measures original events below B, stale intermediate above B and final combined projection below B. The finish-order fixture proves success/partition equivalence, not a separately executed old-scheduler failure. Actual Card/Phone pending-work tests cover cancellation/resumption, workspace accounting and configured winner selection; private pipeline tests separately exercise pruning an executing scanner. The serial HTTP scheduler does not claim that cross-event cutoff interrupts a currently executing scanner.
- Warnings-denied Clippy, formatting/whitespace checks, schema generation, UI lint/typecheck/Biome, **53 UI unit tests, fourteen focused browser cases**, and production build passed. Final source/test/schema/UI hashes match the gate snapshot.

```sh
cargo check --locked --profile ci -p agentgateway --lib
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo run --locked --profile ci -p xtask -- schema
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
git diff --check
# From ui/
pnpm lint
CI=1 pnpm test:e2e --grep 'buffered inspection|buffered Chat tool scope|Enabled Chat tool-only|Enabled Chat mixed scopes|global Enabled masks respect' --workers=2
pnpm build
```

The initial full gate found one older admission assertion still rejecting mixed message/tool built-ins. It now verifies the scoped capability while retaining custom/empty/unsupported-scope rejection controls; the full gate was rerun.

Rust 1.100.0 selected explicitly; Node 26.13.0/pnpm 12.18.0 differ from repository pins without toolchain/lockfile changes. Default members exclude xtask/fuzz; PostgreSQL/Keycloak/live-provider prerequisites were not enabled, so internal skips can exceed ignored cases. Providers and browser configuration APIs are mocked. Actual Messages-provider-to-Chat conversion and H1/H2 delivery are exercised; other tool routes/live provider compatibility are not inferred. Component bounds are not total RSS or hard CPU limits. These are local results, not GitHub CI or deployment evidence.

Other native tools, relevant request/ToolOutput paths, Realtime, transcript/continuation support, separate email-token restoration integration and recognizer accuracy remain open. No upstream publication, main/dranik merge, deployment or production configuration change belongs to this stage.


## SG-40 — Buffered native Responses tool input

Delivered in [3bfa5202](https://github.com/luxms/agentgateway/commit/3bfa5202f04884edecbf2712637e0c32f324ea0f) (runtime/tests) and [d3a1c86b](https://github.com/luxms/agentgateway/commit/d3a1c86bc4790adcac3cb0372183fcaf1e6ad753) (UI/schema). This N1 stage is an additional optional Buffered capability, not a claim that the upstream base previously promised decoded native ToolInput. The [native tool contract](streaming-safeguards-responses-tools.md) records exact fields, signature association, component limits and N2 requirements.

Explicit YAML `streaming: Buffered` admits local Regex/built-in response guards with YAML `scope: [toolInput]` or `[messages, toolInput]` for native Responses function and custom calls. Function arguments expose independent decoded JSON string values; custom input remains one plain string. The shared `tool_arguments` extraction preserves Chat behavior, original keys, numeric lexemes, whitespace and untouched string tokens. The existing native lifecycle/copy ledger and complete ordered evaluator remain authoritative. Messages-only remote guards may coexist; remote ToolInput, hosted tools and incremental Responses tools are not admitted.

Every changed added/delta/done/item/progress/terminal representation is sanitized through the existing copy manifest. Exact no-op wire, incomplete status, identity and metadata remain intact. Function sidecars share one preparation path for adapter serialization and final replay, preventing mutations from disappearing or later guards from seeing stale leaves. Decoded aggregate, encoded arguments, canonical staging, repeated replacement copies and escaped replay have separate checked component bounds; this is not a total-RSS guarantee.

Separate signature carriers bind using actual terminal replay order. Empty reasoning may disappear, a reasoning carrier can expand into multiple Thinking/Redacted blocks, and duplicate call IDs require adjacency followed by FIFO association. Direct immutability remains separate from carrier assignment. Recognized nested carriers use existing decoders; carrier payloads and descriptors are bounded. A final protected call is immutable before any guard executes. Earlier reasoning layouts may evolve, but their carrier payload identity/order cannot conflict or disappear. The independent converter oracle verifies the final target rather than reproducing the new binding implementation.

### Local validation — 2026-12-31

- Final default-member Rust tests/benches/examples: **5,652 passed, 0 failed, 7 ignored**, 19 harnesses. **45 new tests/cases**, with one obsolete native-Responses rejection case removed: net **44** over SG-39.
- Fifteen runtime functions, fifteen HTTP cases, twelve native ledger tests and three shared-decoder tests. A runtime matrix covers 90 detector/family/action/placement combinations. Exhaustive logical cuts apply to the escaped-email/Unicode/numeric fixture; other built-ins use three logical placements plus bytewise transport, not every combinatorial partition.
- Warnings-denied Clippy, repository formatting/whitespace, schema generation, UI lint/typecheck/Biome, **53 UI unit tests, fourteen focused browser cases**, and production build passed. Final source/test/schema/UI hashes match the gate snapshot.

Function results use independently authored structured complete-leaf oracles; custom input uses the native complete plaintext visitor. Tests check every replay copy, mixed scope order, immutable match/nonmatch behavior, terminal-only suffixes, strict JSON roots, exact large numeric tokens, repeated-copy budgets and message growth after function shrinkage. Messages-only Webhook-after-local-tool behavior is exercised here; reverse/cloud ordering remains earlier shared-path evidence. Native function/custom Mask/Reject H1/H2, function Audit/incomplete, pre-header deadlines/CEL and actual Chat-to-Responses conversion have HTTP evidence. Nested signature association uses actual Responses-to-Gemini request conversion, not a live cloud provider.

The first full run had **5,651 passed and one failed**: the new converted HTTP fixture assumed a function at output index zero and a preserved Chat call ID. The existing converter emits an empty assistant message first and generates a native call ID. The corrected fixture verifies that message and the generated identity across every tool copy. No production behavior was relaxed. Formatting/import order and two Clippy test cleanups were applied before the final full run.

```sh
cargo run --locked --profile ci -p xtask -- schema
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
git diff --check
# From ui/
pnpm lint
CI=1 pnpm test:e2e --grep 'buffered inspection|buffered Chat tool scope|Enabled Chat tool-only|Enabled Chat mixed scopes|global Enabled masks respect' --workers=2
pnpm build
```

Rust 1.100.0 selected explicitly. Node 26.13.0/pnpm 12.18.0 differ from repository pins; no toolchain/lockfile change. Default members exclude xtask/fuzz; PostgreSQL/Keycloak/live-provider prerequisites were not enabled, so internal skips can exceed ignored cases. HTTP providers and browser configuration APIs are mocked. Cancellation evidence covers awaiting terminal/EOF, not CPU preemption inside complete regex. Provider-captured tool content is not claimed sanitized. These are local results, not GitHub CI or deployment evidence.

At the SG-40 checkpoint, N2 incremental native tool scopes remained open; SG-41 below delivers that increment. Other tool protocols/request/ToolOutput, hosted tools, Realtime, transcript/continuation support, separate email-token restoration integration and recognizer accuracy remain open. Changed N2 calls require a terminal signature fence before release; callable input must not be modified provisionally and justified with a later error. No upstream publication, main/dranik merge, deployment or production configuration change belongs to this stage.


## SG-41 — Enabled native Responses tool input

Delivered in [3a50cab2](https://github.com/luxms/agentgateway/commit/3a50cab282bd1714083b4289687d842ed3a2a7e3) (runtime/tests) and [d2b5f2ad](https://github.com/luxms/agentgateway/commit/d2b5f2adf3217f872aa846240d6eea12e808b6d1) (UI/schema). This is an additional admitted capability, separate from upstream-base defect fixes. The [native tool contract](streaming-safeguards-responses-tools.md#n2-implementation-enabled-native-tool-scopes) describes exact fields, signature timing, original/transformed ownership and release limits.

One optional native tool adapter uses the existing Responses ledger, strict decoded function helper, scoped built-in pipeline and configured outcome order. YAML `streaming: Enabled` admits the five existing built-ins with `scope: [toolInput]` or `[messages, toolInput]`, including separate guards in configured order. Function arguments inspect decoded string values; custom input is plain text. Calls without a semantic Mask hit may progress after item closure. Any Mask hit retains the call through terminal signature association, even if final bytes equal the original. Late signatures promote the earliest original Mask guard to Reject before modified callable input can be released. Suppression retires output but retains this evidence.

Both Chat and native tools share atomic destination/dependency/escaped-size preflight. Native terminal events allow checked `2B` intermediate staging so an expanding first call can coexist with a shrinking sibling; final serialization still requires `B` and retained JSON obeys the aggregate wire budget. This was a source-review correction, not an executed failure against the former implementation. The final regression measures original/final/intermediate sizes and proves both call orders against Buffered. Native message and tool transformed histories share `B`, with actual live-owner tests in both directions. Original history, an active encoded-function clone, decoded strings and scanner workspace have distinct component bounds; total process memory is not claimed to equal `B`.

### Local validation — 2026-12-31

- Final default-member Rust tests/benches/examples: **5,687 passed, 0 failed, 7 ignored**, 19 harnesses; **35 additional cases** over SG-40: ten runtime functions, sixteen HTTP cases, seven adapter tests, one actual pending-work cancellation test and one full-event-quota EOF test.
- All five detectors and Mask/Reject/Audit are compared with complete-leaf and Buffered oracles. Escaped/numeric/no-op fixtures cover every valid logical UTF-8 cut; transport cases include whole bodies and one-byte frames. This is not exhaustive over all possible multi-cut partitions.
- H1/H2 covers unchanged-call progress, Mask terminal withholding, late signature rejection, native inspection-error delivery and clean EOF. Actual Chat-to-Responses conversion verifies native identities and copies. Direct/nested signature carriers, duplicate IDs, original guard-order holes, true EOF/trailers, reciprocal history budgets and actual pending Card/Phone cancellation also pass.
- Warnings-denied Clippy, schema generation, repository formatting/whitespace, UI lint/typecheck/Biome, **53 UI unit tests**, **fourteen focused browser cases**, and the production UI build pass. Source/test/schema/UI hashes match the final test snapshot.

Initial validation corrected one test-owned string type and two unused production imports/helpers. Executable failures exposed invalid Added lifecycle statuses, a shared-history fixture that did not reach concurrent archive ownership, a cancellation assertion applied to attempts without observed pending work, and fixtures that exhausted piece counts before byte limits. Final fixtures use precise diagnostics and generous-budget controls, directly observe pending work, and account for BOM/control-comment SSE overhead. No production limit or success assertion was relaxed. The recorded full runs progressed from four failures to one fixture-size precondition failure, then zero; the intervening focused run is retained in local evidence.

```sh
cargo run --locked --profile ci -p xtask -- schema
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
git diff --check
# From ui/
pnpm lint
CI=1 pnpm test:e2e --grep 'buffered inspection|buffered Chat tool scope|Enabled Chat tool-only|Enabled Chat mixed scopes|global Enabled masks respect' --workers=2
pnpm build
```

Rust 1.100.0 selected explicitly. Node 26.13.0/pnpm 12.18.0 differ from repository pins; toolchain and lockfiles are unchanged. Default members exclude xtask/fuzz; PostgreSQL/Keycloak/live-cloud prerequisites were not enabled, so internal skips can exceed ignored cases. HTTP providers and browser APIs are mocked. The browser cases exercise existing guard configuration flows, not a live native provider. Component bounds and cooperative scheduling are not hard RSS/CPU guarantees. These are local results, not GitHub CI or deployment evidence.

Other native tool protocols/request/ToolOutput, hosted tools, Realtime, transcript/continuation support, separate email-token restoration integration and recognizer accuracy remain open. Arbitrary incremental regex and remote ToolInput are not admitted. Buffered remains explicit. No upstream publication, main/dranik merge, deployment or production configuration change belongs to this stage.

## RT1 — Existing Realtime containment repairs (SG-42–SG-45)

Runtime and regressions: [11a1057d](https://github.com/luxms/agentgateway/commit/11a1057d2e03054d68f7e68a392e0626bdc58f1b). The [Realtime contract](streaming-safeguards-realtime.md) distinguishes these existing-path corrections from RT2 verified release boundaries and complete-response guard precedence. Buffered remains an explicit YAML setting for admitted HTTP operations; this stage does not add a fallback, change the default, or admit Realtime response Mask/Buffered.

- **SG-42:** the native request adapter maps concrete instruction, message/transcript and plain tool-output text fields to the shared ordered policy evaluator. Validated changes reach actual upstream frames; unchanged events retain their original wire. The optional mutation validator and bounded remote helpers protect field cardinality/roles, event size and logging order. Local malformed/mapping/resource/configuration failures cannot become FailOpen, while a genuine local-fixture service outage retains that policy. Bounded moderation requires one result per submitted field. Ordinary HTTP evaluation still passes no Realtime validator/limit.
- **SG-43:** the existing WebSocket decoder now supplies bounded complete messages to guarded inspection. Invalid continuation, masking, UTF-8, decoder/JSON failures and aggregate payload/raw-fragment limits terminate instead of bypassing guards. Interleaved controls remain separate. Guarded upgrades do not offer unsupported compression and reject unsolicited extension negotiation before downstream 101; Disabled and unguarded handshakes retain their original behavior.
- **SG-44:** a concrete response/item/content ledger replaces connection-global pending text/blocking. It reconciles all covered text/transcript copies, inspects final-only/residual content, keeps blocked ownership through terminal/retrieval copies and cancels only the known affected response. Completed text retires under aggregate live limits; later complete copies are reinspected. Unbound complete assistant copies are inspected without inventing a response ID; pending copies wait for binding/completion. Audio bytes remain uninspected, and previously delivered text/audio cannot be recalled.
- **SG-45:** two-message bounded write queues and scoped writer futures replace detached tasks. Reader completion/error drops the other direction and drains writers under a deadline. Terminal error enqueue is separately bounded so a saturated output queue cannot prevent entering teardown. Delivery of an error under backpressure is best effort.

Source review corrected a zero-progress decoder loop at partial payload boundaries, bounded regex replacement allocation during shared evaluation, exact moderation result coverage, unsupported WebSocket extension negotiation, and terminal-error enqueue outside the drain deadline. The independent test engineer added actual duplex and HTTP 101 peers; these decode and observe wire rather than calling only implementation helpers.

Initial execution exposed refactor wiring omissions and old test-call signatures, then a shared direct-ledger fixture spelling (`Reject` instead of the supported `reject`). Those were corrected; production admission/limits were not weakened to accept the fixtures. Three obsolete unbounded wrapper functions were removed after their callers moved to the existing optional-limit helpers. No new dependency, public configuration field or UI source change was introduced.

Local final-source validation (2027-01-01, Mac local time):

| Command / gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,726 passed, 0 failed, 7 ignored, 19 harnesses**; 39 additional regression cases. Passed again after lint-only cleanup. |
| `cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields` | Passed with warnings denied. |
| `cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true` | Passed. |
| `cargo run --locked --profile ci -p xtask -- schema` | Passed; no generated schema diff. |
| Final source identity | Rust 1.100.0 explicitly selected; recorded hashes cover 691 Rust/manifest files. Final hashes matched after all gates; no Rust/manifest drift. |

Local artifacts: `/tmp/streaming-safeguards-rt1-final-tests.log`, `/tmp/streaming-safeguards-rt1-clippy-final.log`, `/tmp/streaming-safeguards-rt1-fmt-final.log`, `/tmp/streaming-safeguards-rt1-schema.log` and `/tmp/streaming-safeguards-rt1-final-source.json`. GitHub CI and deployment are separate evidence.

The new evidence consists of four message-decoder tests, five direct ledger tests, nineteen duplex tests, one moderation-coverage test and ten actual HTTP 101 cases. See the [execution matrix](streaming-safeguards-tests.md#rt1--realtime-containment-execution). No live OpenAI/Azure/Bedrock/Google service was called. Existing optional PostgreSQL/Keycloak prerequisites were not enabled; internal skips can exceed the reported ignored count. Default Cargo members exclude xtask/fuzz; schema generation is separate. Local component bounds and paused-time backpressure tests are not RSS/CPU or live-network latency guarantees. No new browser result is claimed because UI source is unchanged.

At the RT1 checkpoint, RT2 still needed to replace the legacy response-window release/ordering behavior for admitted built-ins; the subsequent validated RT2 increment below delivers that scope. RT1 alone does not promise sensitive-prefix protection, audio privacy, historical byte equality after retired text, complete RFC close-code validation, opaque native tool coverage or shared integration with the separate email-token restoration feature. Identity tombstones remain bounded, so long sessions can exhaust the documented ownership quota despite completed text retirement. No upstream publication, main/dranik merge, deployment or production configuration change occurred.


## RT2 — Incremental Realtime built-ins (SG-46–SG-48)

Shared evidence extraction: [074d8e3e](https://github.com/luxms/agentgateway/commit/074d8e3e). Runtime, admission, UI and regressions: [459cdee7](https://github.com/luxms/agentgateway/commit/459cdee7).

**Locally validated.** This increment follows published RT1 (`4b545b91`). The [RT2 contract](streaming-safeguards-realtime-incremental.md) records the exact admitted fields, ordering, retirement and resource boundaries. The implementation reuses `MaskPipeline` and extracts `SequenceEvidence` from the HTTP sequence owner; no fake SSE adapter or second detector/guard-order engine is introduced.

- **SG-46:** messages-scope built-in Reject/Mask/Audit sequences inspect independent Realtime text/transcript channels incrementally. Concrete field receipts and FIFO-only transformed histories sanitize delta, part/item, terminal and later complete retrieval copies. Actual lexical closure, rather than a WebSocket frame or window threshold, resolves candidates. Complete copies after retirement are fresh bounded inspections, not lifetime equality checks.
- **SG-47:** a later observed Reject suppresses its response immediately but cancellation and configured rejection wait for the earlier guard's outcome to settle. Cancellation targets only still-active responses; findings in terminal or retired copies still block without sending obsolete cancellation commands. A valid completed/incomplete/cancelled terminal closes produced text without claiming model success. Failed/disconnected operations retain only factual partial evidence. Empty operations emit no verdict; connection logs aggregate severity while metrics retain once-per-scope factual outcomes. Preparation and retirement preflight precede outcome publication.
- **SG-48:** the WebSocket handler receives the exact effective prompt guard admitted for the selected backend attempt. Backend-preferred whole-policy replacement remains unchanged. Backend-only guards, replacements and Disabled/empty overrides cannot be lost by reconstructing route-only policy after HTTP 101.

Source review additionally required atomic same-event grow/shrink checks; cached aggregate charges and held-event retirement references; persistent work credit across input chunks; and an explicit prepared-Forward batch allowance. Known nonempty signature/encryption/annotation metadata is unsupported under Mask, including on otherwise nonmatching text; empty placeholders follow the existing absence convention. Reject/Audit preserve these fields. No signed mutation, audio privacy, native tool-input or Realtime Buffered capability is implied.

The prior Buffered decision is unchanged: explicit YAML `streaming: Buffered` supports admitted HTTP operations and complete-response regular expressions. There is no silent fallback from Enabled and no default-mode change.

Local final-source validation (2027-01-01):

| Gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,776 passed, 0 failed, 7 ignored, 19 harnesses**; 50 additional cases over RT1. |
| Focused `realtime_incremental` runtime tests | **21 passed**; includes actual pending Card/Phone cancellation and ready-task scheduling. |
| Clippy with warnings/disallowed methods/fields denied | Passed on the final source snapshot. |
| Repository `cargo fmt --check` | Passed. |
| `cargo run --locked --profile ci -p xtask -- schema` | Passed; no generated schema diff. |
| UI `pnpm lint`, `CI=1 pnpm test:e2e`, `pnpm build` | **53 unit tests**, typecheck/Biome, **135 browser tests** and production build passed. |
| Source identity | All **695 Rust/manifest hashes** matched the final verified snapshot after the gates; Rust 1.100.0. |

Local logs: `/tmp/streaming-safeguards-rt2-final-tests-second.log`, `/tmp/streaming-safeguards-rt2-fixture-tests.log`, `/tmp/streaming-safeguards-rt2-clippy-second.log`, `/tmp/streaming-safeguards-rt2-fmt-check.log`, `/tmp/streaming-safeguards-rt2-schema.log`, `/tmp/streaming-safeguards-rt2-ui-{lint,e2e,build}.log`; source manifest `/tmp/streaming-safeguards-rt2-final-source.json`.

The first broad run exposed two test-fixture defects: the cooperative-work fixture did not reach the actual yield threshold, and cancellation was sampled before actual pending scanner work. The corrected fixtures retain real scheduling/privacy assertions and observe owned Card/Phone work; the final full repeat above passed without production changes for those corrections. Node 26.13.0/pnpm 12.18.0 differ from the pinned 26.15.0/12.29.0; tool versions and lockfiles were not changed. Default-member Rust gates exclude xtask/fuzz; optional PostgreSQL/Keycloak/live-cloud prerequisites were not enabled. Browser configuration APIs and provider peers are local fixtures. These are local validation results, not GitHub CI, live-provider, deployment or hard RSS/latency guarantees.

Remaining integration work: verify shared-helper adoption with the separate email-token restoration feature in an isolated checkout. Other native tools, opaque audio, arbitrary incremental regex/custom/remote guarantees and recognizer accuracy remain explicitly outside this delivered capability. No upstream publication, main/dranik merge, deployment or production configuration change occurred.

## Separate email-token compatibility checkpoint

The required shared-helper integration was implemented and verified on isolated `feat/streaming-safeguards-token-integration`, combining this branch at `419d0bf8` with tokenization `b4d7cea0`. See the [pinned integration contract and evidence](https://github.com/luxms/agentgateway/blob/4114d196/architecture/streaming-safeguards-token-integration.md). That branch contains merge/admission compatibility [81976909](https://github.com/luxms/agentgateway/commit/81976909), shared replay helper adoption and combined regressions [950878bb](https://github.com/luxms/agentgateway/commit/950878bb), and evidence `4114d196`. This main-targeted PR does not import tokenization or modify its existing upstream-backed branch.

The combined final snapshot passed **5,828 Rust tests, zero failed, seven ignored across 19 harnesses**, Clippy with warnings denied, repository formatting, schema generation, UI lint/typecheck/Biome/**55 unit tests**, **146 browser tests**, and production build. All **698 Rust/manifest hashes** matched after the gates. The added 15 HTTP cases and two unit tests exercise real issued-token splits, Unicode transport cuts, guard ordering, all existing restoration fields, progressive versus Buffered delivery, combined pipeline cancellation and restored-output limits. These combined-branch results are separate from the safeguards-only RT2 results above.

Buffered restoration processes sanitized replay inside its existing deadline/output bound and retains trailers separately; restoration still follows response guards. A shared SSE rewrite helper removes duplicate framing logic without merging recognition and restoration engines. Integration-only review IDs INT-01/02 are documented on that branch, distinct from the SG fixes proposed by this PR. Inherited incremental-restoration trailer, signed-stream, EOF-completion and transient-allocation limitations are explicitly retained; no all-API tokenization or deployment guarantee is claimed. Local fixtures, optional-environment skips and UI tool-version differences are recorded in the integration evidence.

This completes the scoped helper-compatibility task. Unadvertised protocol/tool/audio capabilities, arbitrary incremental custom/remote guarantees and recognizer accuracy remain follow-up work; the documented admitted cells and explicit Buffered mode are the delivered scope. No upstream publication, main/dranik merge, deployment or production configuration change occurred.

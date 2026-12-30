# Streaming safeguards implementation plan

> [!IMPORTANT]
> This is staged work based on `main` at `bca645ec`. The [architecture](streaming-safeguards.md) defines the target contract; a stage is complete only when its acceptance evidence is recorded. Documentation, a draft PR or containment fixes alone do not certify safe incremental enforcement.

Tracking: [Luxms issue #4](https://github.com/luxms/agentgateway/issues/4).

Prepared with substantial AI assistance. The [test plan](streaming-safeguards-tests.md) is the acceptance specification. Keep this plan's completion statements synchronized with actual implementation and test results.

## Base and dependency boundaries

The earlier review examined another revision containing email tokenization. The current `main` base does not contain that feature. Reproduce findings against this base before changing code; earlier copied-source probes are supporting evidence, not current end-to-end verification.

Do not import tokenization, branding, packaging or deployment changes into this branch. Preserve the tokenization implementation on its owning branch. Verify shared-helper adoption in a separate integration checkout and publish any tokenization-specific adjustments separately on that branch, rather than importing the feature here. Small shared transport, identity and protocol helpers may eventually serve both consumers, but exact-marker restoration and detector candidate recognition remain separate engines. No compatibility layer for a never-merged tokenization configuration is required here; existing upstream streaming and guard configuration does require an explicit migration contract.

Changes are developed and reviewed on a scoped `feat/` branch and published to the Luxms fork first. A draft PR targeting fork `main` is a review vehicle, not authorization to diverge the mirror or deploy. Integration into the release branch and upstream publication remain separately tracked. Keep feature branches until merged into both release and upstream branches.

## Stage status

| Stage | Scope | Initial status |
| --- | --- | --- |
| S1 | Containment and truthful diagnostics | In progress; implementation and independent review started, runtime validation pending |
| S2 | Small protocol/channel/release helpers | Planned |
| S3 | Explicit Buffered execution | Planned; enum value is not yet available |
| S4 | Proven incremental built-ins and masks | Planned; current Enabled is not certified |
| S5 | Additional protocols, tools and Realtime | Planned per capability cell |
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

**Completion:** parser fixtures preserve non-content metadata and channel separation; chunk partitions cannot alter extraction; pending/parsed/raw retention limits are tested; lifecycle and backpressure tests use the actual body implementation. No helper implementation alone enables new public protection claims.

## S3 — Explicit Buffered execution

**Depends on:** S1 and S2.

* Add `Buffered` to the existing field and generated schema, plus mode-aware runtime/UI dispatch. Merge modes monotonically and validate effective known attachments transactionally; preflight dynamic formats before provider invocation.
* Collect within size/deadline budgets before committing response headers. Apply the complete existing ordered guard pipeline to semantic content.
* Replay sanitized deltas and all terminal copies while preserving representable metadata and identity. Reject remote output changes that the adapter cannot map safely.
* Start with Chat Completions text and explicitly representable mutation kinds. Publish that limited capability matrix; do not imply all remote guards or APIs are supported.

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
4. Resolve shared-helper dependencies with the tokenization branch in a separate integration checkout. Publish any needed helper-adoption adjustments separately on its owning branch while preserving its marker engine, current privacy ordering and supported channel coverage; rerun its own split and restoration tests. This main-targeted PR must not import the whole feature.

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

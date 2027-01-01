# Streaming safeguards: test and release gates

Maintainer quick reference: [fix list and review map](streaming-safeguards-review-map.md).

> **Status: implementation plan.** Passing a stage proves only that stage's stated contract. Containment does not establish safe incremental detection. A future capability is unavailable until its required tests pass in the product implementation.

This plan accompanies the [architecture](streaming-safeguards.md) and [implementation sequence](streaming-safeguards-implementation.md). The implementation starts from Luxms `main` at `bca645ec`. The earlier audit used `8fc31ace`; its executable probes identified useful regressions but do not certify this branch. `main` does not yet contain the separate email-token restoration feature, so restoration non-regression gates apply when shared code is integrated with that feature.

## Test organization and evidence

Use the smallest test layer that demonstrates a requirement, then add integration coverage where the requirement crosses layers:

| Layer | Location / purpose | What it cannot establish alone |
| --- | --- | --- |
| Detector unit tests | Existing `crates/agentgateway/src/llm/policy/recognizers/tests.rs`; recognized spans, validation and candidate completion | Protocol identity, wire ordering or client disclosure |
| Stream state-machine tests | `crates/agentgateway/src/llm/policy/streaming_guardrails.rs`; controllable `http_body::Body`, evaluator and frame sequence | Actual HTTP header commitment and socket cancellation |
| Decoder tests | `crates/llm/src/parse/sse_decoder.rs`; framing, UTF-8 bytes, size accounting and EOF | Whether decoded bytes were inspected before release |
| Protocol golden tests | Existing `crates/llm/src/tests/` fixtures and protocol test modules; complete translated/re-encoded streams | Full gateway policy dispatch or database ownership |
| Gateway integration | Existing LLM mock-provider helpers in `crates/agentgateway/tests/tests/llm.rs`, plus a controllable streaming provider where timing matters | Live provider compatibility beyond the exercised fixtures |
| UI/database tests | Guardrail editor and existing configuration API tests; effective settings, revision control and atomic saves | Detector correctness without corresponding runtime tests |

Follow `crates/llm/AGENTS.md`: extend representative golden fixtures when practical, and keep focused tests for state-machine invariants. Test synthetic values only. No paid provider calls or production configuration changes are needed.

The repository `make test` selectors (`--tests --benches --examples`) run Cargo's configured default workspace members. They exclude the `xtask` and fuzz workspace members; do not describe these results as an all-members fuzzing campaign. Locked CI-profile runs use the same selectors with `--locked --profile ci --no-fail-fast`.

For every stage, record the tested commit, exact command, result and applicable environment in the tracking issue/PR. Separate product tests, standalone copied-source harnesses, CI, manual UI observations and deployed behavior. Historical probes that assert a defect are reproductions, not a passing security gate. Convert them to assertions of the corrected behavior before counting them as regression protection.

## Common test oracle

For an admitted complete logical response, compute the reference result by applying the configured guards **in order**, including their existing sequential mutations. Compare finalized streamed logical fields and rejection decisions with that reference. Do not independently union recognizer hits on the original text: earlier masks may change what later guards see.

For enforcing `reject` and `mask`, no original bytes belonging to an unresolved sensitive candidate may be released before the decision. `audit` deliberately permits inspected sensitive content and records its detection. Inspection errors are a separate result, not evidence that the text passed. Preserve and test any explicit evaluator failure policy; parser/representation failures must not silently become successful inspection.

Network segmentation must not change the result. Provider delta segmentation must not change finalized matches or transformed logical content. Whole-event retention can change the timing or amount of harmless prefix released before a later rejection; do not demand identical chunk sizes or timing. Buffered mode, unlike live incremental mode, releases neither response headers nor content before full validation.

## S1 — Containment and terminal behavior

### Required cases

- A configured streaming `mask` never becomes silent `Allow`. Until real mutation support exists, validate the unsupported effective combination or return an explicit failure through the protected path. Nonstreaming masking retains its existing result.
- An oversized event fails without forwarding its unchecked content. Test oversized first event, safe event then oversized event, oversize followed by valid content, and an unfinished oversized line.
- Malformed JSON in a completed protected data event and truncated ordinary SSE at EOF fail without flushing held original data. Valid metadata-only objects, comments, empty output, usage events and `[DONE]` remain valid where the protocol permits them.
- A complete ordinary event at EOF without `[DONE]` follows the explicit protocol completion contract. Do not conflate a missing optional sentinel with malformed framing.
- Held data is evaluated/released before trailers; blocked/error paths discard held data and pending trailers. A trailer-only body retains its trailer.
- Upstream read error, fail-closed evaluator error, parse error and rejection are terminal. Poll again at least twice: no held bytes, trailers or later upstream frames appear. Use a counting body to verify upstream polling stops after terminal failure.
- Test `Poll::Pending` from upstream and evaluator, including resumption. No duplicate evaluation or release; no busy loop.
- Preserve explicit evaluator `FailOpen` behavior where supported and distinguish it from detector success. A permissive evaluator cannot make another strict evaluator's rejection pass.

### Exact event-limit fixture

Use the event below without changing JSON whitespace:

```text
data: {"choices":[{"delta":{"content":"alice@example.com"}}]}

```

Compute the limit from the actual fixture's nonblank line lengths in the test rather than hard-coding a number copied from a differently serialized fixture. For a counted line size `L`, test configured limits `L-1`, `L` and `L+1`: only `L-1` is oversized. Repeat with LF, CRLF, initial BOM, comments/ignored fields, multiline `data`, and a single transport frame larger than the event budget. Line endings and initial BOM are excluded by the existing decoder accounting; field prefixes and nonblank comment/ignored lines count.

Run one frame, per-event frames, every two-part byte split including both endpoints, and bytewise delivery. Assertions must inspect every emitted frame before the terminal error; collecting only the final `Result` can hide data that escaped earlier.

### S1 completion

All new tests pass in the actual crate, existing relevant decoder/stream tests pass, and supported normal traffic retains its bytes/order. This stage does **not** claim to fix the threshold/prefix or artificial-word-boundary defects below.

## S2 — Shared protocol and channel infrastructure

Test channel identity before implementing more recognizers. S2 begins with Chat Completions; the other protocol cases below become mandatory as their adapters are added in S5, not as a prerequisite for the first shared helper:

- Chat Completions choice index × text/reasoning/refusal field; independent parallel tool indexes and argument kinds.
- Responses output/item identity × content index × field.
- Anthropic block index × text/thinking/tool field.
- Gemini candidate × part/function-call identity, using actual protocol semantics rather than invented fallback keys.
- Interleave two channels so one contains `alice@` then `example.com`, while the other inserts harmless text. The first channel must still match. Conversely, `alice@` in one channel and `example.com` in another must not create a match.
- One event references multiple channels, one committed and one unresolved: keep the entire event until all required spans are safe. Metadata and terminal events cannot overtake that event.
- Repeated/missing identifiers, unknown content-bearing shapes, explicit completion and terminal snapshots follow documented adapter behavior. Unknown non-content metadata is preserved.
- No-op transformations preserve original frames where promised. A rewritten event retains unknown metadata, IDs, usage and ordering; JSON escaping is handled by serialization.

Shared extraction must not force unchanged streams through a lossy conversion IR. Bound retained event bytes and channel count, including many tiny events and a single event holding multiple unresolved channels.

### First Chat Completions channel increment

Exercise the actual response-guard evaluator with the built-in Email rule. Keep the initial fixtures below the existing evaluation threshold to distinguish channel correctness from the still-open candidate-release defect. Repeat matching and nonmatching cases with one transport frame, per-event frames, every two-way byte split and bytewise delivery:

* Choice 0 emits `alice@`, choice 1 emits harmless delimited text, then choice 0 emits `example.com`: reject without releasing held original content.
* Choice 0 emits `alice@` and choice 1 emits `example.com`: permit byte-for-byte; no invented email across choices.
* Repeat with reordered choice arrays and with content, reasoning and reasoning_content fields on the same choice. Continuations within one field must match; halves in different fields must not.
* Known `reasoning_details` text/summary remains inspected in its own per-choice legacy bucket. Test separation from simple fields and other choices; this does not certify identity among distinct detail items inside the bucket.
* Missing, negative, fractional or string choice indexes on inspected nonempty text fail terminally. Empty text, role-only and usage-only metadata create no text channel and remain usable.
* Reach the channel cap exactly, then exceed it across later events. The excess must fail before its original content can be released, even after previous clean windows have passed. Include multiple fields per choice, not just choice count.

Use a gateway HTTP integration test to prove that client Chat Completions selects this path after translation. Include Disabled Chat Completions and another native client protocol as dispatch regressions. Unit tests calling a Chat-specific constructor alone cannot establish production routing.

Remote evaluators still receive synthetic text windows, not a complete conversation or protocol-native choice identities. Channel separation may increase their call count. Preserve one evaluator and aggregate outcome per configured guard and response; make no claim of complete contextual equivalence until the Buffered/capability work establishes it.

### Bounded feeds, retention and scheduling

Use the production wrapper, retaining the existing decoder. The first retention increment has these gates:

* Record actual evaluator windows at text sizes 1023/1024/1025 and around the consumed-wire trigger. Compare one frame, per-event delivery, all two-way byte splits and bytewise input. A later unparsed event must not affect the current trigger.
* Put a control-only prefix longer than the wire trigger between two text deltas. Its grouping with the next data event must not change evaluation windows. Cover LF, CR, CRLF, BOM, ignored fields, multiline data and allowed unterminated `[DONE]`.
* Exercise worst-case CRLF overhead at the exact counted event-line limit and one byte above it. The raw-wire budget must not incorrectly reject valid events just because newline bytes are excluded from the decoder's line-byte budget.
* Feed one source frame much larger than the derived retention budget, containing many valid small events. Observe high-water marks in the actual body: bounded wire and decoder lengths, bounded pending semantic text, and a separately reported unread source-frame length. Verify complete unchanged output; do not infer an RSS bound from these counters.
* An always-ready stream of empty frames must yield, wake and resume to EOF without output or repeated upstream EOF polls. Many tiny events in one large frame must leave work for subsequent polls.
* Cancellation during a pending evaluator must release its future and an owned unread source allocation. Once upstream EOF is known, retain its body while final evaluation is pending, avoid further reads, and drop it on completion or cancellation.
* Zero event budget must terminate empty/blank-control streams without a busy loop and reject data. An overflowing derived retention budget must fail before polling upstream or allocating the advertised budget.
* At the gateway HTTP layer, compare a combined provider body with a provider that waits until the client receives a safe threshold-sized event before sending a later violating event. Both must produce the same safe prefix and rejection. This verifies client-visible behavior; direct body partition tests establish exact transport-partition invariance.

> [!IMPORTANT]
> These scheduling tests deliberately retain the legacy window semantics. Making their outcome independent of network grouping does not prevent unresolved sensitive prefixes from escaping. The S4 privacy oracle remains a separate, unmet requirement until commitment is implemented.

When the tokenization feature is available, run its existing tests and the marker fixture `Привет <AGW_EMAIL_<request-id>_0> 世界` across every marker split, every transport-byte split, bytewise delivery and interleaved supported fields/tools. Verify exact restored text, invalid/unknown markers, explicit choice completion, raw EOF, `[DONE]`, error events and channel limits. Preserve the distinction between explicit completion flushing a literal incomplete marker and raw truncation failing. New field support requires its own test and signed-content decision; do not treat these results as all-API coverage.

## S3 — Explicit Buffered mode

Use a local mock provider that pauses before its last delta and exposes whether the gateway cancelled its body:

1. Start the gateway request with `streaming: Buffered` and assert that headers and body are not observable while the provider is paused.
2. Send a final violating value; assert the configured rejection status and no original response content.
3. Repeat with permitted content and `mask`: parse replayed SSE and reconstruct each logical field. Every delta and terminal/aggregate copy must contain the sanitized result, with preserved IDs, finish information and usage.
4. Test a remote mutation that changes choice cardinality/identity or cannot be projected safely. Return an explicit unsupported-mutation error; never replay original content after a successful mask verdict.
5. Exercise total response budget, per-event budget, timeout, evaluator error, client disconnect and provider error. Verify bounded retained data and upstream drop/cancellation, without claiming remote generation necessarily stopped.

Prove that periodic provider bytes cannot extend the overall deadline, and that a missing required deadline is rejected before the provider call. Keep the original absolute deadline through collection, guard evaluation and replay preparation. Hold the translated body/logger owner through the final verdict and test its lifetime when evaluation is pending.

Mutation-budget tests must exercise intermediate growth, not only final replay size: repeated rules that expand each character into a replacement label, multiple fields whose combined size crosses the budget, and a later rule matching an earlier replacement. Check growth before allocating the oversized replacement, preserving sequential semantics; a final size check or async timeout alone is insufficient.

Configuration tests cover omitted/default `Disabled`, serialization of all three modes, and monotone merged mode `Buffered > Enabled > Disabled`. Compile the effective global/provider/model attachment: a global fragment that becomes valid under model Buffered must not be rejected prematurely. A failed UI/database save changes neither persisted configuration nor the running generation; revision conflicts remain rejected.

Reject Buffered Realtime before HTTP 101 when the selected protection and mode are known at upgrade. If a session selects the relevant model or operation dynamically after upgrade, reject that operation before invoking the provider; do not promise a new HTTP status on an established WebSocket. The mere existence of another Realtime route must not invalidate unrelated chat configuration. Model listing, operational APIs and API families outside the policy retain their documented routing behavior. UI shows effective mode/source, delayed-first-byte consequence and excluded coverage; it does not silently change modes when a rule is added.

## S4 — Proven incremental candidates and masking

Run actual built-in recognizers, not only substring evaluators. Compare against complete-response ordered-guard semantics for every admitted fixture.

### Threshold and lexical regressions

| Fixture, as consecutive text events | Required corrected outcome |
| --- | --- |
| `" " * 1018 + "alice@"`, then `"example.com"` | Email reject: no `alice@` prefix escapes. Mask: one replacement, no original email fragments. Audit: complete original text plus detection. |
| First event adjusted to 1023, 1024 and 1025 extracted UTF-8 bytes | Same logical detection/privacy result across all transport partitions; no threshold-dependent bypass. |
| `"x" * 768 + "4111111111111111 " + "x" * 239`, then `"y"` | No false card match caused by discarding the real preceding `x`. |
| `" " * 1008 + "4111111111111111"`, then `"9999"` | No false rejection of the completed nonmatching 20-digit run at a temporary 16-digit end. |
| An email-like unresolved candidate beyond the configured cap | Explicit inspection failure before releasing its unresolved prefix; no truncation to an apparently safe suffix. |

Also include real preceding/following word characters, punctuation, newline, non-ASCII context, split UTF-8, adjacent values and invalid checksums. ASCII and Unicode-space phone fixtures must exercise whole-candidate partitioning, not assume the maximum single number length proves a stable prefix. A delta boundary is never semantic EOF. A semantic channel end can finalize a candidate.

Run each selected fixture in one frame, per-event frames, every two-part split, bytewise input and reproducible seeded partitions. Separately vary provider content-delta boundaries at every character boundary. Exhaustive splits of a finite fixture do not imply exhaustive partitions of arbitrary input; report that scope accurately.

### Mask projection and resource gates

- One match spanning several deltas produces exactly one replacement. Reconstruct content to detect duplicated markers or dropped harmless text.
- Adjacent/overlapping matches and multiple guards preserve existing ordered mutation semantics. Test a first mask that changes a later guard's input.
- Track original offsets independently of replacement length and UTF-8/JSON encoding size. A replacement longer/shorter than the original, including escaped characters, must project correctly.
- All terminal copies agree with sanitized deltas. Inconsistent snapshots or unsupported signed mutations fail explicitly.
- Long harmless output is released progressively; a test that buffers the entire response does not satisfy incremental completion. A long unresolved candidate may stall or fail at its budget, but must never flush on timeout to appear responsive.
- Include slow consumers, many channels, evaluator delays, pending-event saturation and large input frames. Validate retained structures and high-water accounting; a payload-byte bound alone is not proof of a process RSS cap.

Enable a detector/action/protocol capability only after its complete gate passes. SG-17 establishes the exact singleton email Reject/Mask Chat capability; SG-18 adds singleton phone after its whole-candidate, evaluator-cost and guarded-body gates. Card/SSN/SIN finite pattern lengths still require genuine left/right lexical context. This does not admit the broader Audit or ordered multi-rule targets above.

## S5 — Tools, additional protocols and Realtime

For every newly advertised adapter, repeat S2–S4 for its actual wire format and conversion paths. Bedrock behind a supported client conversion is distinct from native Bedrock streaming.

Tools need fragmented JSON, split escapes, JSON-in-JSON and semantic values: `alice\u0040example.com` must be inspected as the decoded email. Include strings, numbers, object keys, malformed payloads and parallel calls. Numeric-value masking cannot emit invalid JSON or silently change schema type; unsupported actions fail explicitly. Signed/opaque fields are not silently rewritten or described as inspected plaintext.

For Realtime, include multiple concurrent response IDs and blocked text repeated in text-done, item-done and response-done. An intermediate done event must not reset blocked state. Confirm request masking changes the actual outgoing frame, cancellation targets the correct response and protocol-native errors are usable by a client. Exercise bounded WebSocket messages, timeouts, disconnects and final snapshots. HTTP status assertions stop being meaningful after upgrade.

## S6 — Recognizer accuracy, separately reviewed

Broader card prefixes/lengths, email syntax or SSN/SIN rules change the recognized language. Give each change positive and negative fixtures, including invalid checksum/structure and surrounding context. Re-run both complete-text and incremental gates against the new contract. Do not count improved transport handling as improved real-world detection accuracy, or use an accuracy change to hide an unresolved buffering defect.

## Commands and reporting

Run focused product tests while iterating, using the repository-pinned toolchain and lockfile:

```sh
cargo test --locked --profile ci -p agentgateway --lib streaming_guardrails
cargo test --locked --profile ci -p agent-llm --lib sse_decoder
cargo test --locked --profile ci -p agentgateway --lib llm::policy
```

For gateway integration changes, use the `integration` target and the new test's actual module/name filter, then the broader relevant suite. Verify filters select nonzero tests; a successful zero-test run is not evidence. When tokenization is present in the tested branch, also run its actual module filter and the boundary cases described above.

Before marking an implementation increment ready, follow contribution checks:

```sh
make lint
make test
```

Schema changes also require `make generate-schema check-clean-repo`; UI changes require the pinned pnpm dependency install, `pnpm lint` and relevant `pnpm test:e2e` tests. Current CI includes Linux, macOS and Windows proxy tests; Linux database/identity-service checks need their configured disposable dependencies. Local focused results do not imply those CI jobs passed. Never use production databases for validation.

A known compatible `CARGO_TARGET_DIR` may reuse build artifacts, but do not run simultaneous builds against the same target directory, relax the lockfile or claim that a previous binary validates changed source. Record environmental blockers separately from test failures. Keep the PR draft while required gates or advertised capability cells remain incomplete.


## S3 initial Buffered evidence

The initial production path has three complementary test layers:

- `llm/policy/buffered_chat/tests.rs`: complete choices/fields under transport and delta partitions; exact unchanged wire and escaped/coalesced replay; control headers/BOM/CRLF/multiline data; usage, finish and terminal behavior; signed/unrepresentable fields and logprob duplicates; raw/event/canonical/replay bounds; intermediate/aggregate regex growth and errors.
- `llm/tests/buffered_tests.rs` plus policy/admission/config tests: actual runtime body ownership through verdict/replay, single guard log/metric outcome, preserved early provider usage, typed expired request/body deadlines, ordered mask effects, monotone modes, selected-operation preflight and effective attachment validation.
- `tests/tests/llm_buffered.rs`: real gateway/provider HTTP exchanges prove delayed headers, split-email mask/reject, configured rejection status, no-provider-call admission failures, ordinary non-streaming behavior, request-only Realtime rejection, and absolute timeout despite an active trickle. Local fixture cancellation is observed without claiming remote inference cancellation.

Run the focused Rust cells with:

```sh
cargo test --locked --profile ci -p agentgateway --lib --test integration buffered
```

UI browser cases exercise explicit mode selection, Buffered eligibility, valid all-model promotion versus an unpromoted sibling, preserving masks/revisions and existing file ownership. Their configuration API is mocked: these browser cases do not establish PostgreSQL transaction behavior. Schema generation, full Rust regression, UI checks and final result counts are recorded alongside the published commit in the tracking issue.

## SG-11 — Duplicate-key containment in existing SSE inspection

The Buffered and existing Enabled inspectors share one private strict JSON parser. Tests use raw JSON strings so constructing a `serde_json::Value` cannot erase the duplicate before the guard receives it.

- `streaming_guardrails/duplicate_tests.rs`: both existing body variants, every two-part byte split and byte-at-a-time delivery; duplicate content in either order, delta objects, choice indices, escaped key aliases, nested metadata and surrogate-pair aliases. Parser failure discards held prefixes, drops the upstream owner, never polls it again and cannot become Allow or be bypassed by a FailOpen evaluator.
- The same tests preserve byte-exact valid numeric/scalar/nested metadata, repeated keys in different objects, and FailOpen behavior for an actual evaluator failure.
- `tests/tests/llm_streaming_json.rs`: four real HTTP cases cover both duplicate-content orders, valid Enabled passthrough and unchanged Disabled passthrough. Enabled may fail before HTTP headers or while reading the body; neither path may release the held original bytes.
- Existing Buffered duplicate-key, recursion and numeric-value tests remain unchanged and validate the extracted parser's other production caller.

This is parser containment, not evidence that legacy overlap windows protect all sensitive prefixes or that Realtime now uses strict JSON parsing.

## S4 first incremental SSN Reject gate

The first capability uses the existing complete SSN recognizer and Buffered response guard as independent behavioral references. It does not duplicate the patterns in a test harness.

- `recognizers/common/finite/ssn_tests.rs`: all five existing SSN forms, every legal delta cut, real Unicode left/right contexts, provisional endings, repeated compaction and more than 500 KiB of harmless input with bounded candidate state.
- `chat_events/tests.rs`: shared classifier acceptance, signatures, null/empty fields, metadata, terminal semantics and retained metadata accounting. Buffered's existing collector/replay tests remain the compatibility oracle; its sole test edit changes a registry reference type without changing assertions.
- `streaming_guardrails/committed_tests.rs`: actual body output compared with Buffered across all SSN delta cuts and HTTP byte cuts; separate choices/four fields, exact controls/line endings, long streams and idle-channel stalls, cancellation, errors, trailers and truthful single guard outcomes. Additional cases verify `[DONE]` remains held on later failures, a 400 KiB active event yields and resumes without partial release, exact metadata/choice/association limits, reuse of retired associations and recovery of an 80-event ready backlog with its terminal marker and trailers.
- `tests/tests/llm_streaming_ssn.rs`: actual gateway/provider HTTP fixtures gate provider completion on receipt of committed harmless output. A split SSN stays withheld until its real right boundary; a word continuation changes the final decision. Configured CEL rejection bodies are preserved without promising a late HTTP status change.
- The proxy plan test admits only the exact single-rule response capability, preserving Disabled/Buffered and other protocol/policy selection. Existing regex, windowed, Buffered and nonstreaming tests remain required.

Use `cargo test --locked --profile ci -p agentgateway --lib --test integration ssn` for the first frontier/admission/HTTP slice; it does not select every wrapper/classifier test. The full Rust regression command above supplies the complete gate, with final counts and environment limitations recorded in the implementation evidence. UI tests check that the precise capability and legacy limitations are both visible; they do not prove server-side detection.


## S4 incremental SSN Mask gate

The Mask cell is deliberately narrower than Reject: exactly one effective SSN/messages rule, client Chat Completions, content/refusal text only. A later signature cannot retroactively make emitted reasoning safe to rewrite, so nonempty reasoning is rejected before its event is released.

- `recognizers/common/finite/ssn_tests.rs` compares original-coordinate edits with the unchanged complete mask recognizer, exercises provisional Unicode boundaries and retreats a commitment cut that would split a finalized match. Repeated edits demonstrate retirement without using transformed offsets.
- `streaming_guardrails/mask_tests.rs` compares assembled output with Buffered for every SSN delta cut and HTTP byte partition. It asserts marker placement in the first nonempty source piece, suppression of later pieces, independent choices/fields, duplicate-pattern coalescing, escaped text and preserved SSE controls/line endings. Unchanged events remain byte-exact.
- Resource/lifecycle cases exercise long mask-heavy streams, candidate and output budgets, serialization growth from legal numeric normalization, no original replay on failure, truthful Mask/Allow/no-verdict metrics, and owner cancellation before and after actual release. An 80-event blocked queue exercises multiple release batches with rewritten data and final trailers; errors after `[DONE]` cannot release the terminal marker. A 400 KiB event must yield during semantic scanning and resume without partial event release. Exact serialized-output and pre-coalescing candidate-span limits are tested at the boundary and one unit below it.
- `tests/tests/llm_streaming_ssn.rs` adds real HTTP fixtures where the provider waits for the client to receive a cross-delta `<SSN>` replacement before completing. A separate fixture demonstrates the explicit late-reasoning failure after harmless progress.
- Policy, merge and preflight tests permit only the effective single-rule capability, retain explicit Buffered promotion, and reject other protected streaming client APIs before provider dispatch. UI tests cover implicit/explicit Mask selection and rejection of combined policies; browser APIs remain mocked.

Focused commands are `cargo test --locked --profile ci -p agentgateway --lib mask_tests` and `cargo test --locked --profile ci -p agentgateway --lib --test integration ssn`. Neither replaces the full regression gate. One Mask result means a sanitized replacement was prepared for release; a parser/resource error alone must not become a detector Reject or Allow. Whole-event serialization is bounded but synchronous, and no test here proves a hard CPU preemption deadline or cancellation of remote inference.

## S4 Canadian SIN gate and shared finite engine

The closed finite-detector set now includes SSN and Canadian SIN. The existing SSN frontier fixtures move to `recognizers/common/finite/ssn_tests.rs`; assertions remain unchanged apart from neutral resource-error text and explicit constructor arguments. A different maximum width or a new enum case is not, by itself, a proof of stream eligibility.

- `recognizers/common/finite/sin_tests.rs` compares Reject and original-coordinate Mask edits with the unchanged complete SIN recognizer over unformatted, hyphenated, spaced and mixed-separator forms, every delta cut, Unicode word boundaries, actual completion, repeated compaction, and exact candidate quotas. Examples accepted without a valid checksum preserve the current detector contract. Actual overlapping formatted candidates test the recognizer's non-overlapping match selection across every cut and chunk widths 1–23.
- `streaming_guardrails/sin_tests.rs` compares both actions with Buffered across delta and HTTP byte partitions, checks detector-specific `<CA_SIN>` placement across events, independent choices/fields and unchanged nonmatching SSNs, and exercises overlapping candidates, bounded long streams, truthful metrics, cancellation, malformed/unsupported input, and exact serialized output limits for the longer marker.
- `tests/tests/llm_streaming_sin.rs` reuses the existing gated HTTP provider fixture. Reject must deliver harmless SSN-shaped text before a later selected SIN is blocked; Mask must deliver one cross-delta `<CA_SIN>` replacement while the provider waits for client progress. These are local fixtures, not live-model certification.
- Policy/merge/preflight tests carry an explicit detector/action capability through admission, reject mixed Mask rules/guards and other unreviewed built-ins, preserve explicit Buffered promotion and nonstreaming behavior, and retain client-protocol restrictions. UI tests permit implicit/explicit single SIN Mask and reject mixed SSN/SIN Mask rules.

SIN's current patterns contain no checksum validator. A checksum or issuance-rule change belongs to S6 with separate fixtures. Native protocols, mixed transformed-stage pipelines, other detectors and email-token restoration integration retain their own gates.


### Incremental credit-card gate

The exact single-rule Chat credit-card cell must preserve the existing regex selection **before** Luhn validation. Both Reject and Mask use the same conservative raw-candidate frontier. Required evidence:

- All current prefix patterns, group-width combinations and supported separator forms, with checksum-valid and checksum-invalid values, compared with the complete recognizer. Do not replace current detector semantics with card-brand standards.
- Provisional valid prefixes that become invalid after another digit; Unicode word boundaries and four-byte decimal digits reaching the 68-byte raw match bound.
- Actual invalid-raw overlap suppression (`4000 4000 4000 4000 4008` and formatted/Unicode variants), accepted cross-pattern overlap, repeated compaction and source offsets. Compare complete Mask output with the production policy implementation.
- Before every release frontier, coverage of every committed source byte must equal the complete oracle. A card component may remain open beyond that frontier, but all covered emitted bytes must be suppressed under its single marker. Final output equality alone cannot prove this privacy invariant.
- Working-context and raw-candidate quotas for both actions, including invalid candidates and completion; bounded failure must not become a detector finding or release held originals.
- Body tests compare logical fields with Buffered across tested delta/HTTP splits, retain exact original wire for unchanged content, isolate channels and verify truthful metrics. Malformed/unsupported/lifecycle failures must remain terminal.
- Real HTTP tests require harmless Reject output and spanning Mask output before provider completion. A connected accepted-card list must Reject before provider completion; Mask must emit one marker before a paused provider is allowed to continue the same component far beyond the working budget, then preserve the complete one-marker oracle. A paused provider holding a checksum-valid provisional prefix must produce no premature release or rejection; an invalid extension then completes unchanged.

These tests certify only the admitted Chat cell. They do not complete mixed-rule pipelines, email/phone frontiers, reasoning mutation or other protocols.


### Persistent card scanner and open-component gate (SG-16)

- Convert the prior invalid-chain and connected-list exhaustion regressions to progressive success, preserving the actual complete-recognizer assertions that established those cases.
- Preserve invalid per-pattern cursor positions beyond compaction; reject mismatched cursor cardinality, non-UTF-8 cursor positions, invalid frontiers and source arithmetic overflow. Raw candidate limits still apply before checksum filtering.
- Compare the same approximately 2,000-byte connected list at `B = 4096` in one, medium and small deltas; all must succeed. Repeat long-component output with per-event, whole-wire and bytewise HTTP delivery.
- Extend a component after its marker was released, then close it and emit a second independent marker. Strict overlaps share a marker; adjacent source edits keep separate markers in the actual insertion/projector test.
- At a full component quota, extension must succeed while adding a new disjoint component fails with the retained-edit diagnostic. Use head-of-line blocking to keep the quota occupied and assert no original replay or fabricated verdict on failure.
- Test cancellation, terminal quota errors, exact output limits and unchanged invalid-list wire. Keep distinct scanner-candidate and component budgets; do not preserve an avoidable batching error as the required outcome.

No UI or public schema changes are required for this correction. Existing SSN/SIN, Buffered and shared protocol/lifecycle regressions remain required.


### Incremental email gate

The [email contract](streaming-safeguards-email.md) targets the stored ASCII pattern, not an RFC reinterpretation. Its two unbounded runs require a distinct commitment proof; do not place email in the finite detector width table.

- Compare intervals with the unchanged complete regex over structural-string enumeration, all ASCII class substitutions, Unicode delimiters and every scalar cut of named examples. Per-prefix checks must prove that every committed covered byte has a replacement; final equality alone is insufficient.
- Preserve failed-candidate fallback (`a@b@c.d`, `a@b..c@d.e`, `a@b+c@d.e`) and nonoverlap after a valid match (`a@b.c@d.e`, `a@b.c+d@e.f`, `a@b.c.@d.e`). The pending dot belongs to the next candidate if its preceding domain does not extend.
- A valid email prefix may Reject immediately. Mask must emit one marker, then extend the same component through a long domain after that marker was actually released. A pending dot stays uncommitted until resolved; true finish preserves an unmatched trailing dot.
- Charge unresolved original bytes even when scanner state stores offsets only. Prove exact-limit failure without original replay for long local/pre-valid domain runs, and bounded progress for long already-valid domains. Large and small deltas must not acquire different results because of an avoidable internal batch quota.
- Cover full component slots, closure with no further text, adjacent matches, multiple choices and fields, Buffered parity, unchanged wire, bytewise HTTP, errors, cancellation and truthful outcomes. A finish-only event must release the old component's accounting slot once its source was released.
- HTTP fixtures must gate provider continuation on real client observation of harmless Reject output or a Mask marker; mocks must exercise the gateway's actual configured response buffer limit. A separate paused-provider fixture sends 1,024 local-part characters without a domain and requires both actions to withhold all content until the domain arrives. Reject then emits only the exact configured error event; Mask emits exactly one marker.
- Preserve SG-06 transport scheduling coverage in two cases: its original explicit custom regex and 1,024-character window, plus the verified email detector with an equally sized prefix terminated by a real space. An unresolved local run is not a safe release fixture for the verified detector.
- Admission tests cover exact singleton selection, implicit Mask, effective inherited policies, unsupported scopes/mixed rules and client protocol preflight. UI tests keep unsupported mixed-rule and Buffered-promotion regressions while admitting each proven singleton detector.

This gate does not certify reversible token restoration, phone detection, mixed-rule pipelines or native protocols. Existing finite/card tests must retain their assertions after any internal enum relocation.


### Phone evaluator prerequisite gate

This gate validates the reusable evaluator; it does not admit a streaming phone policy. See the [phone contract and measured scheduling decision](streaming-safeguards-phone.md).

- Preserve the complete recognizer's exact raw capture selection, consumed leading separator, true-source `^`, Unicode byte offsets, 255-tail-character bound, invalid raw-match consumption and regional result spans/scores. Use fixed results observed from the original implementation, not expectations generated by the new row engine.
- Retain the fixed later-word witness: `+49 30 1234` selects a shorter number, while adding `5678` changes the selected number within the same raw candidate. No partial DP decision may be exposed before all rows finish.
- Check zero, one and many rows; exact completion; completed-resume idempotence; refusal of premature result extraction; borrowed/owned input; independent source lifetime; Unicode offsets and different resume groupings. Complete recognition and resumable work must execute one shared algorithm.
- Keep an ignored observational timing probe for ten bounded candidate shapes. Assert each fixture is exactly one complete raw candidate and record actual per-row samples rather than dividing whole duration by word count. Measure cold whole-candidate calls separately; do not add wall-clock pass/fail thresholds.
- Before later admission, add production-body poll tests counting actual evaluated rows (at most one per poll), including finish_reason across four fields, DONE over multiple channels and multiple pending candidates at EOF. Verify wake/resume progress, source holdback, cancellation ownership and checked absolute offset translation. These body/scanner gates are not supplied by the row-unit tests.


### Incremental phone integration gate

The [phone contract](streaming-safeguards-phone.md) uses one persistent raw regex cursor and the same resumable whole-candidate evaluator as complete recognition. The evaluator prerequisite alone is not evidence of streaming safety.

- Compare exact original-byte spans with the complete recognizer over every scalar cut of named candidates, Unicode contexts, the actual 771-byte raw bound, invalid raw candidates, repeated compaction and genuine source-start anchoring. A failed raw candidate must remain consumed.
- Finish all DP rows before emitting any edit or finding. Preserve the fixed later-word witness, and test exact edit quotas with multiple results from one candidate: sufficient quota returns all results; insufficient quota fails without returning a partial list.
- Charge aggregate retained source against the operation's existing buffer limit `B`. Account separately for one active evaluator's derived `MAX_PHONE_WORK_BYTES` logical workspace before allocation. Test retirement, exact source exhaustion, checked offsets and one-large-delta versus smaller-delta equivalence with a dense candidate at `B=4096`. These are component accounting tests, not allocator/RSS measurements.
- Exercise the actual guarded body against the Buffered oracle with logical delta partitions, whole/event/bytewise transport and every two-way HTTP byte partition. Verify independent choices/fields, unchanged controls, trailers, parser/duplicate-key errors, metadata-only outcomes and no output after terminal failure.
- Count actual evaluator rows inside `Body::poll_frame`, rather than counting calls to a wrapper. Each poll executes at most one DP row; pending work wakes and resumes through choice finish, DONE, multiple fields and multiple raw candidates at EOF. Cancellation while a row is pending drops the upstream owner without inventing a verdict or releasing held source.
- Use gated HTTP fixtures for Reject and Mask when later words/digits change the complete phone match, progressive Mask beyond the working budget, and early Reject. The provider may advance only after the client observes the intended safe output.
- Admit only a singleton messages-scope phone rule for streamed Chat Completions. Test inherited policies, default Mask, explicit actions and client protocol preflight. UI tests must admit this singleton while retaining mixed-rule and Buffered-promotion negative assertions.

This gate does not certify phone accuracy, mixed-rule ordering, reasoning mutation, other native protocols or reversible token restoration. Buffered remains an explicit operator choice.


### Built-in Reject-set composition gate

The [composition contract](streaming-safeguards-reject-sets.md) applies to multiple built-in rules inside one messages Reject guard. Compare every nonempty subset of the five detectors with the complete original guard/Buffered oracle. Rule reordering and duplicates must preserve the same custom rejection and one guard outcome; duplicates must not multiply phone rows or source allowances.

Exercise representative logical delta cuts separately from every two-way HTTP byte cut, plus bytewise transport, multiple fields/choices, safe-prefix delivery and unresolved-email holdback beyond other detectors' horizons. Prefix privacy uses the earliest complete-recognizer match across the selected set. Preserve exact harmless wire and all singleton Mask regression assertions.

Budget tests must include transient finite context/tail copies, not merely final retained bytes. Test synchronized bulk versus small-delta processing; at `B=2048`, two channels of `x560!` succeed while a third exhausts the shared budget. At `B=512`, Email+SSN with choice 0 containing ten emoji and choice 1 holding 458 unresolved ASCII bytes reaches the scalar-fallback boundary: finishing choice 0 first cannot allocate its 16-byte context from the remaining 13-byte allowance, while closing the email-holding choice first frees sufficient space. Both cases must avoid original replay or fabricated verdicts on error.

Count actual phone evaluator rows per body poll through finish/DONE across fields, and test cancellation and malformed events. Admission/inheritance tests distinguish one guard with several rules from multiple guards; the latter remain outside this verified composition. UI and HTTP fixtures must install the complete intended policy once, rather than relying on a second policy attachment to replace the first.


### Singleton SSN/SIN Reject working-copy gate (SG-20)

Observe logical bytes at the actual context-copy and retained-tail replacement sites, with the shared body supplying its aggregate retained-source count and working allowance. Returned tail sizes alone cannot prove peak temporary storage. Exclude spare String capacity, allocator bookkeeping and parser/RSS memory from this explicitly component-level claim.

- At `B=2048`, retain 21 channels of 32 ASCII bytes, then append a 1900-byte field to one channel. Both events fit their event/wire limits. The old unsliced operation held 252 source bytes plus a 1912-byte context. Require successful unchanged output under per-event, whole-wire and bytewise delivery, every observed copy within its allowance, and every channel's terminal context checked.
- Require direct fixed-scanner append/finish success at the exact allowance and failure before allocation or position changes when the next scalar/context cannot fit. A valid singleton body's metadata cap leaves substantial finish headroom; do not invent an unreachable body-level finish-overflow fixture.
- Place SSN/SIN values across the adaptive internal feed boundary, compare complete/Buffered recognition, and inspect output for sensitive prefixes. Cover a real Unicode left nonmatch, a right-word continuation that cancels the provisional match, and a paused upstream that ends on a candidate without a real boundary.
- Cancellation must drop the upstream owner without releasing held candidates or recording Allow/Reject. Preserve existing Mask, composite, card and phone regressions; this change does not admit another policy/protocol capability.


### Actual delimiter progress and bounded Card drain gate (SG-21)

The [delimiter contract](streaming-safeguards-delimiters.md) applies only to the existing admitted Chat cells. It does not add ordered Mask admission.

- Feed every existing marker through all five built-ins, both actions and scalar partitions. Compare complete-recognizer spans/masked text; cover real Unicode predecessors, finalized values before `>`, provisional values after it, and unfinished deltas that are not lexical boundaries.
- Retain a released `>` as Phone's possible raw consumed prefix. Test later word/digit changes, repeated compaction and the true-source start anchor. Preserve whole-candidate evaluation and one actual DP row per body poll.
- At `B=384`, use a sub-68-byte raw Card chain with more than six raw matches and no complete Card/Phone finding. Count raw work once with at most six candidates per step; compare exact wire and one Allow across multiple fields/choices and both choice-finish and DONE. Check a later Phone Reject and cancellation after the first actual Phone row following Card completion.
- Observe actual finite allocation sites, distinguishing an already-owned pending context from a new copy. Check every fresh/resumed logical peak against `B`, require a genuine terminal retained-context observation, and preserve failure for a genuine disjoint-result quota.
- Actual HTTP: all five detectors with Reject and Mask must deliver `<EMAIL_ADDRESS>` before the provider can continue. Subsequent split sensitive text must be replaced or yield the exact configured error without leaking source or forwarding DONE after rejection.

Dropping a body while a Card drain itself is pending is source-reviewed, not directly exercised by these new tests. Existing cancellation tests cover retained Card candidates and the Card-to-Phone handoff. Add the exact pending-Card lifecycle case before ordered pipeline admission; do not claim it as executed coverage now. No UI, schema, detector accuracy or additional protocol admission changes belong to this gate.


### Ordered built-in Mask composition gate (SG-22)

The [ordered Mask contract](streaming-safeguards-ordered-masks.md) requires a real per-channel chain inside the existing Chat body, not independent matches over original text. Its compiled capability must retain raw rule order and duplicates through effective-policy admission and runtime consistency checks.

- Compare all 25 detector pairs with the complete ordered-rule/Buffered oracle, plus anchored SSN-before-Email and reversed results, duplicate and three-stage sequences. Independently vary semantic delta cuts and HTTP byte partitions; keep unchanged wire exact.
- Preserve choice/content/refusal identities, already-empty fields, covered continuation fields and barrier ownership. Genuine completion must pass through every stage; field boundaries must not finish detectors. Errors, nonempty reasoning and trailers retain the existing explicit behavior.
- Gate real HTTP provider continuation on first-marker observation, for both long Email and connected Card components followed by each of the five detectors. Continue beyond the configured buffer with exactly one marker. Additional order/duplicate/three-stage HTTP cases check transformed semantics before provider completion.
- Observe aggregate scanner, queued and final-output bytes and shared records/edits at real ownership transitions. Observe temporary finite copies at their actual internal allocation scopes. Test grouped/split source, independent channels, retirement, and distinct source/record/output exhaustion diagnostics.
- Check raw duplicate stage metadata before scanner-vector allocation at the exact constructor limit and immediately below it. Duplicates cannot be replaced by a set to evade the charge.
- Count actual Phone rows per body poll and distinguish pending targets from live workspace. Drop the concrete body only after observing an actual pending Card drain; assert upstream-owner release and no invented guard verdict.
- Direct helper reservation test: drive the actual pipeline to a pending Card/projectable prefix, constrain only the private projection allowance, assert deferral preserves complete owned state, then resume under the original valid budget and compare with the complete oracle. This is deliberately a helper transaction test, not a claim of a reachable production failure.
- UI persistence must preserve raw Mask order and duplicates, default/explicit Mask, complete effective-policy constraints and request masks. Existing custom-mask/multiple-guard negatives must remain meaningful after built-in composition becomes supported.

Multiple response guards, custom/remote incremental mutations, reasoning masks, other native protocols and reversible token restoration remain separate gates. No automatic Buffered fallback is permitted.


### Multiple built-in Reject guard precedence gate (SG-23)

The [multiple-guard design](streaming-safeguards-multiple-guards.md) preserves configured guard order, not first-observed matching order. Only the pure built-in Reject slice is implemented here; Mask/Audit/mixed guards retain later acceptance gates.

- Exercise the actual complete and Buffered evaluator as an oracle for selected rejection body/status/headers, CEL synthetic rejecting-guard context, configured outcome order and per-guard metrics. Separate guards of the same kind must remain separate entries; skipped guards have no entry. Reference-only Mask/Audit tests must not imply Enabled support.
- For multiple Reject guards, an early later-guard finding cannot publish its rejection while an earlier guard might match future text or a different choice. Test both earlier-late-positive and earlier-clean-completion cases, and an immediate first-guard finding. Include all five detector types, raw guard duplicates and overlapping memberships.
- Keep semantic cuts independent of HTTP partitions, choice and content/refusal/simple-reasoning identities, actual terminal completion and unchanged safe wire. Existing singleton and ordered Mask paths must remain unchanged. Compare raw configured order after effective global/model merges and runtime plan checks.
- After a tentative finding, stop client content but continue only necessary earlier recognition. Stream well beyond the operation buffer budget, checking retained source, decoder and wire bounds. Retire dead detector state in bounded steps before further input; repeated configured guards must not duplicate Phone scan work. Each actual Phone row still yields.
- Check parser/read/deadline errors, trailers and cancellation while precedence remains unresolved: no held original replay, no DONE leak and no fabricated final guard verdict. An already settled first-guard rejection may stop before unread future errors; do not claim complete-collection error equivalence for unread input.
- Raw guard metadata must be checked before runtime ledger/outcome allocation even for valid empty responses. Test the exact two-guard bound and one byte below it. Valid empty completion records one Allow per configured guard; malformed input or cancellation does not.
- Real HTTP must demonstrate early safe-prefix delivery, no later-candidate response before earlier settlement, selected CEL body, and long suppression/drain with an actual gateway policy. Browser persistence keeps guard order, duplicates and distinct rejection bodies while explaining possible verdict delay and no implicit Buffered fallback.

These gates do not certify mixed guard mutation, remote services, native protocols, detector accuracy, process RSS or hard latency. Retain explicit scope and local-versus-CI evidence in the implementation plan.


### Multiple pure built-in Mask guard gate (SG-24)

The [pure-Mask contract](streaming-safeguards-mask-guards.md) extends the existing ordered pipeline across separate guard boundaries. It does not promote mixed actions or custom/remote masks.

- Compare all 25 ordered detector pairs split across guards against the actual complete guard loop applied to Buffered collected content. Assert transformed content **and each guard's outcome/metric**, including default Mask, duplicate rules/guards, multi-rule guards and three-guard chains.
- Exercise logical delta cuts separately from HTTP byte cuts, Unicode, interleaved choices, content/refusal isolation and barriers that must not become lexical boundaries. Gated actual HTTP cases must release sanitized long open Email/Card components before provider completion through each following detector.
- On valid completion, publish all configured outcomes in order. On cancellation or parser/read failure, publish only Mask effects whose original events have successfully entered the prepared release queue. Never infer Allow for unfinished guards, or report a held mutation because unrelated output was prepared.
- Make a later-discovered effect belong to an earlier original event: partial publication must use the minimum original-event witness. Capture logs during raw upstream and outer HTTP observer destruction, rather than only after all bodies have dropped.
- Check raw combined guard/stage metadata admission even for empty streams, shared text and serialized-output failure, actual pending Card cancellation, one actual Phone row per poll, successful trailers and malformed terminal data.
- Validate effective inherited guards and exact runtime capability equality, including changed guard boundaries with an identical flattened rule sequence. Native formats, mixed actions, custom rules and non-messages scopes remain negative controls. Preserve existing singleton behavior and explicit Buffered admission.
- UI must preserve raw order, guard boundaries, duplicates and default/explicit Mask. Adding a second Mask guard must save; mixed-action controls remain rejected. UI APIs in browser fixtures are mocked, not deployment evidence.

No new request-timeout test, real access-log sink test or RSS measurement is claimed by these gates. The observer-on-drop fixture covers the managed-body ownership seam, while additional-channel metadata accounting is source-reviewed alongside tested minimum-constructor bounds. Full shared-path regressions remain required.


### Mixed built-in guard gate (SG-25)

Use the [mixed-guard contract](streaming-safeguards-mixed-guards.md) and actual complete evaluator as the semantic oracle. This gate adds ordered Mask/Reject/Audit, singleton/pure Audit and global Audit retirement without changing the recognizers.

- Cover all 25 detector pairs across seven action boundaries, fixed transformed-text anchors, duplicates, multiple rules, independent semantic/HTTP cuts, and exact visited guard outcomes.
- A later Reject must wait for an earlier future Mask/Audit hit or valid negative completion; an earlier future Reject must win. When all preceding outcomes are already positive, rejection can settle without EOF.
- Global Audit completion must free dormant channel tails, preserve later guard input and drain newly actionable pieces without a second scanner workspace. Count actual Phone rows and test cancellation during pending Card/Phone operations.
- Check sparse abort reachability and observer Drop order: Audit needs a stable hit, Mask needs prepared original-event evidence, and ordinary outcomes after an unresolved earlier Reject are omitted.
- Suppression must remain bounded beyond the buffer size, retire dead stages/replay metadata, and preserve active source offsets, finish continuation and DONE-versus-EOF semantics.
- Preserve pure Mask/Reject paths, scope/native negatives, explicit Buffered admission and exact runtime action/boundary consistency after inheritance. UI permits built-in mixed guards while preserving custom-mask rejection.

Executed counts, failures and source-only review limitations are recorded in the implementation plan, not inferred from this acceptance list.


### Remote Buffered guard gate (SG-26)

Follow the [remote contract](streaming-safeguards-remote-buffered.md). Exercise real local HTTP service calls for Webhook, Bedrock, Model Armor and Azure, preserving the ordinary complete evaluator and exact field coverage.

- Compare ordered local/remote mutations, selected rejection and visited logs/metrics. Hold client headers until remote verdict; preserve unchanged wire/metadata/trailers and managed-owner lifetime.
- Reject invalid count/role/new-field mappings and oversized intermediate canonical results before logging Mask or sending another service call. Preserve missing-versus-empty content.
- Verify request envelopes including escaping, unknown-length replies, smaller backend limits, malformed/duplicate/schema-invalid JSON, and final output bounds. Local failures never inherit FailOpen.
- Distinguish connection/status, remote headers/body/idle timeout and the enclosing absolute deadline. Test stalled bodies after headers, two calls sharing one deadline, explicit cancellation while the second guard awaits a verdict, bare-I/O and length-limit negative classifications.
- Check noncontiguous choice indices against canonical positional remote choices, and rejection CEL against original request headers/model, assembled response model and remote reason. Cancellation must preserve only the validated prefix in owner logs and metrics.
- Use official Model Armor CSAM field spelling; a positive result must survive valid skipped peers. Incomplete or aggregate-only ambiguous negatives cannot record Allow. Azure blocklist positives survive missing category output; Allow requires the configured category coverage.
- Preserve existing response-kind validation: Azure requires YAML `analyzeText` and rejects YAML `detectJailbreak` on responses, including effective inherited attachments. Request-only `detectJailbreak` and ordinary/Disabled controls remain separate. UI identifies Webhook content-only coverage and preserves all remote configuration fields.

Provider mocks validate gateway behavior against explicit contracts; they do not establish live cloud interoperability. Record exact executed cases and remaining gaps in the implementation plan.


### Native Responses Buffered gate (SG-28) and real EOF (SG-29)

Follow the [native Responses contract](streaming-safeguards-responses.md). These gates establish the complete native reference for later incremental work; they do not admit native Responses to the verified Enabled cells.

- Compare all five built-ins and ordered actions against the existing native complete-response evaluator. Independently inspect every original delta, scalar done, part, item and terminal copy; an oracle alone cannot prove wire sanitization.
- Cover output text, refusal, reasoning text and summary text, interleaved item/part identities, prefix snapshots, final-only suffixes and valid completed/incomplete terminals. Preserve incomplete reasons and nested in-progress items without fabricating completion.
- Vary HTTP byte partitions separately from semantic delta cuts, including Unicode, BOM, LF/CR/CRLF, multiline data and generic or typed SSE event headers. An unchanged stream must be byte exact.
- Reject unknown/contradictory identities and lifecycles, sparse terminal coverage, duplicate JSON keys, inconsistent event headers, nonempty log probabilities, failed/error terminals and premature EOF. No inspection failure may fabricate an Allow or expose held originals.
- Inspect annotated or encrypted/signed visible text without losing metadata; refuse mutations to those fields. An immutable reasoning item must not prevent a valid ordinary message mutation. Annotation payloads and opaque tool data are explicit exclusions.
- Exercise native Webhook mapping with local HTTP: unchanged multipart content is a no-op, changed multipart content is ambiguous, and a single mutable output-text field can change while refusal and other fields remain intact. Cloud transport behavior inherits SG-26 tests; native live-cloud interoperability is not claimed.
- Check total wire and canonical/replay budgets, aggregate unchanged fields, and repeated-snapshot expansion before allocating rewritten copies. Do not describe source-order checks as allocator/RSS measurements.
- Real HTTP must withhold headers until the native terminal/verdict, preserve completed/incomplete status, reject malformed or deadline-exhausted streams, and accept the actual Chat-to-Responses writer output.
- SG-29 tests the shared collector independently and both protocol runtime owners: one trailers frame is not EOF. Poll the tail, fail later body errors/data/duplicate trailers, and preserve valid trailers only after actual EOF. Check no Allow/Mask metrics and exactly-once owner cleanup on the late failures.

Executed counts and any corrected test assumptions belong in the implementation evidence. R2 incremental Responses, native tool-scope handling, other protocols and separate reversible-email integration remain open.

### Native Responses incremental gate (SG-31) and shared true EOF (SG-30)

Execution status belongs in the implementation evidence; these are required checks, not claims that the current run passed.

- Compare all five built-ins and Mask/Reject/Audit across output text, refusal, reasoning text and reasoning summary with the complete native evaluator. Compare ordered-copy cases with actual Buffered execution as well. Repeated snapshots must not enter the detectors again; fresh suffixes must.
- Independently split semantic text and HTTP bytes, including Unicode. Preserve interleaved item/part identities, equal copies, final-only content and incomplete status. Reject contradictory, missing or malformed terminal copies without an invented Allow.
- Pause the actual HTTP provider before completion and require a sanitized delta at the client. Reassemble delta text for assertions; JSON records may split one semantic result. Verify every later copy, ordinary native passthrough, translated Chat-to-Responses output and released-copy wire larger than the buffer limit.
- Verify immutable nonmatching fields pass, matching immutable Mask selects its configured Reject, and earlier Mask remains eligible to reject on a future immutable field despite a later candidate rejection. Late incompatible annotation/encryption metadata after prepared mutation must produce a native error without releasing metadata or successful completion.
- Observe actual pending Card work and actual Phone evaluation rows before cancelling; assert owner destruction and only factual reachable outcomes. Verify the original and transformed native history limits independently, with no silent Buffered fallback.
- For native inspection errors, require an error event and normal HTTP EOF under both HTTP/1.1 and HTTP/2. Require the managed observer to receive one semantic error before the error frame and owner destruction. Pre-frame admission failure or sequence overflow may instead require transport failure. An immediate body Err after an SSE error is not a delivery guarantee.
- Exercise the opt-in managed-body reporter through pending polls, late observer attachment, content extraction/restoration/replacement, representation destruction, shared replay and attempt-local reporters. Preserve ordinary transport errors and recording behavior; a reporter must not keep the owner alive or turn cancellation alone into a failure.
- SG-30 runs the shared Enabled wrapper through one trailers frame and actual EOF. Later errors, data (including empty data) or duplicate trailers must fail without terminal release or false outcomes. Test legacy and verified inspectors, cancellation, exactly-once owner cleanup and already-released safe prefixes. This is a follow-up to the branch's SG-03 implementation, not a reproduced original-base bug.

### Native Messages Buffered reference gate (SG-32)

Follow the [Messages contract](streaming-safeguards-messages.md). SG-32 local execution and review results are recorded in the implementation evidence; this checklist defines the scope, not live-cloud or incremental coverage.

- Compare text and visible thinking against complete native evaluation for all five built-ins and Mask/Reject/Audit. Test ordered overlapping detectors, initial nonempty strings, every sensitive-text delta cut, independent block boundaries and sparse/interleaved raw indices.
- Independently vary transport cuts, including multibyte Unicode and CRLF. Require byte-exact no-op replay and canonical reconstruction after masks; preserve raw block indices and unrelated metadata.
- Test signatures already present and arriving late, singular official citation deltas, signed/annotated matching and nonmatching fields, and an unrelated mutable block in the same reply. Preserve opaque redacted thinking and ordinary tool JSON without claiming messages-scope protection over those payloads.
- Run actual local Webhooks: preserve empty choices for nontext blocks, reject manufactured fields/count/role changes before the next guard, and allow representable empty-text replacement. Keep zero-length regex matches consistent with the existing complete evaluator.
- Verify cumulative usage replacement, absent fields, cache subfields, unknown nonempty stop reasons and `pause_turn`; reject contradictory/missing final reason, malformed/duplicate keys, mismatched event names, illegal lifecycle and unsupported content families.
- Check exact input/output limits, intermediate expansion, real EOF after trailers, cancellation, body-owner lifetime and no invented successful guard result on inspection failures.
- Actual HTTP gates must prove delayed headers, configured rejection status/CEL, transformed views for later guards, valid client-facing Messages conversion from supported providers, and unchanged unguarded traffic. Use local explicit authentication/mock endpoints; do not fetch cloud credentials or spend provider tokens.

M2 must immediately reuse the ledger and scheduler for incremental built-ins, with early-release, boundary, late-immutable, ordered-verdict and HTTP error-delivery tests. M1 does not establish those properties or complete the other protocol/tool/Realtime stages.

## SG-33 executed native Messages incremental gate

See the [implementation evidence](streaming-safeguards-implementation.md#native-messages-incremental-inspection--sg-33) for scope and environmental limits. Eleven [runtime functions](../crates/agentgateway/src/llm/tests/streaming_messages_tests.rs), two [actual pending-work lifecycle tests](../crates/agentgateway/src/llm/policy/streaming_guardrails/messages_lifecycle_tests.rs), three [ledger tests](../crates/agentgateway/src/llm/policy/messages_events.rs), and 15 [HTTP cases](../crates/agentgateway/tests/tests/llm_streaming_messages.rs) supplement the unchanged complete/Buffered oracle gates.

Final commands (locked ci profile and the existing toolchain/target directory):

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true
cd ui
pnpm lint
CI=1 pnpm test:e2e --grep 'streaming guardrail settings allow a single email mask' --workers=2
pnpm build
```

Final Rust result: **5,434 passed, 0 failed, 7 ignored** across 19 harnesses; UI unit/browser results: **53 / 2 passed**. Full results cover the final source snapshot. No upstream publication, release merge or deployment is part of this gate.

## SG-34 native GenerateContent Buffered gate

Follow the [GenerateContent contract](streaming-safeguards-generate-content.md). This is G1: explicit YAML `streaming: Buffered`, not incremental Gemini admission. The [implementation evidence](streaming-safeguards-implementation.md) records executed results separately.

- Author assembled visible/thought runs independently of the collector; compare all five built-in detectors and Mask/Reject/Audit with the complete evaluator at every semantic split and representative exhaustive UTF-8 transport partitions. Preserve configured order and changed-text visibility.
- Treat candidate indices as identity, including omitted/null proto-default zero, sparse/interleaved/reordered candidates and duplicate resolved indices. Preserve raw part positions and metadata; adjacent same-kind fragments concatenate without an invented separator.
- A signature must not become a detector delimiter. Test signed/unsigned fragments, empty signed fragments with omitted or opposite thought flags, late candidate attribution, exact unchanged signed wire and immutable Mask rejection. Reject known unsupported attribution aliases rather than accepting an immutability bypass.
- Preserve admitted opaque tool/media parts as non-inspected boundaries. Reject ambiguous unions, transcript-bearing media and resumable continuation protocols until their dedicated semantics exist. Do not claim generic recursive masking.
- Validate actual EOF, post-finish content/usage, cumulative counters, role/response binding, prompt blocks and limit/safety outcomes. Missing finish evidence, malformed/duplicate JSON, invalid aliases/types, usage overflow and source-tail failures must never become Allow.
- Constrain webhook choice changes to one original mutable visible run per changed candidate. Verify no-op multipart mapping, atomic mutation rejection, real sequential remote choices, escaped canonical/replay bounds and exact no-op envelopes.
- Use native Gemini/Vertex mock-provider HTTP tests for URI/model/query and CEL context, delayed headers, configured rejection status, SSE and no-alt JSON-array responses, missing-timeout rejection before provider contact, and the unchanged absolute deadline. These are local protocol tests, not authenticated live-cloud evidence.
- Preserve all earlier protocol, unguarded and nonstreaming controls in the full default-member gate. G2 must separately prove early release, bounded lifetime retention and native error delivery; this G1 checklist makes none of those incremental claims.

SG-34 executed result: **5,463 passed, 0 failed, 7 ignored** in the full default-member command recorded above; Clippy/formatting passed. UI lint and **53 unit tests**, the Buffered admission browser case and production build passed. The 13 runtime functions and 14 HTTP cases run against the final source snapshot; prior protocol regressions remain included. These results establish G1 only.

## SG-36 native GenerateContent incremental gate

Follow the [G2 contract](streaming-safeguards-generate-content.md#sg-36-implementation-and-evidence). Reuse the existing complete-run reference and retain G1 Buffered tests.

- Compare every built-in/action in visible and thought runs at every identifier split, within one event and across events, with independent transport fragmentation. Cover repeated/interleaved candidates, real kind/opaque boundaries, ordered masks and mixed-guard precedence.
- Prove progressive Mask output before provider completion and lifetime text beyond the pending budget. Exercise checked offsets, metadata replacement/growth, and lifetime candidate/run/opaque quotas after descriptor retirement.
- Distinguish `finishReason` from EOF. Flush unresolved candidates only on actual boundaries/EOF; at a full pending-event quota, finishing must use no synthetic wire event or ordinal. Include actual Card/Phone pending cancellation and bounded row scheduling.
- Preserve known signatures and candidate-wide attribution; matching immutable Mask uses configured rejection priority. Late metadata after prepared mutation must deliver a native error without incompatible metadata or a fabricated success terminal. Verify owner/error-reporting order separately from HTTP delivery.
- Exercise real local Gemini/Vertex request URI/query, initial CEL request/header/guard context, SSE and no-alt arrays, H1/H2 errors, and the unchanged existing Gemini-to-Chat path. Post-header native rejection code is 400; configured pre-header status remains a Buffered behavior.

Commands: `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast`; `cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields`; `cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true`. UI: `pnpm lint`, `CI=1 pnpm test:e2e --grep 'streaming guardrail settings allow a single email mask|buffered inspection allows existing local masks' --workers=2`, and `pnpm build`.

Executed final result: **5,501 passed, 0 failed, 7 ignored** across 19 harnesses; Clippy/formatting passed. UI: **53 unit / three browser cases** and production build passed. The 38 new Rust cases cover the final source snapshot; prior protocol controls are included. Local mock evidence does not establish live provider/CI/deployment coverage. See the implementation evidence for the initial CEL test correction and environment limitations.

## SG-37 executed gates — Buffered Chat ToolInput

The [tool contract](streaming-safeguards-chat-tools.md#acceptance-gates) defines the decoded-value oracle, identity/lifecycle rules and preservation requirements. The [SG-37 implementation evidence](streaming-safeguards-implementation.md#sg-37--explicit-buffered-chat-tool-arguments) records exact commands, counts and environment exclusions. Runtime tests use independently authored structured argument values, not the ordinary opaque Chat visitor as a false decoding oracle. Large numbers are compared as original raw argument tokens, not two equally rounded `Value` trees.

The executed cases cover all five built-ins/actions, custom regex, escape/Unicode and semantic cuts, interleaved choices/calls, ordered scoped guards, Messages-only remote mutation, signed-call rejection, malformed/duplicate/trailing JSON, exact no-op wire, numeric/whitespace preservation, aggregate/intermediate/replay budgets, cancellation and absolute deadlines. HTTP cases verify pre-header decisions, native Chat and actual Messages-to-Chat tool conversion, unsupported native client formats with zero provider calls, and Disabled passthrough. Known converted Gemini signature IDs have direct helper and runtime coverage; this does not establish live Gemini/Responses tool-provider compatibility. T2 incremental jobs and other native tool cells retain their own required tests.

## SG-38 executed gates — Enabled Chat ToolInput-only sequences

The [T2a contract](streaming-safeguards-chat-tools.md#t2a-toolinput-only-enabled-inspection) and [implementation evidence](streaming-safeguards-implementation.md#sg-38--enabled-chat-toolinput-only-built-in-sequences) record exact scope and commands. Runtime tests compare independent authored decoded-value results and T1 Buffered where applicable. All JSON root kinds include zero-leaf/empty cases; numeric tokens are compared as bytes. Gated local HTTP proves safe prefix progress, argument holdback until choice finish, actual Messages-to-Chat conversion, Reject/Audit context and H1/H2 inspection-error delivery. Actual pending Card/Phone cancellation checks workspace and owner outcomes; cumulative output>B tests distinguish live retention from lifetime text. Private projector/EOF quota tests establish explicit invariants and are not advertised as live-provider reproductions. The two-500-byte-leaf/B1024 case failed with the old coupled scratch allowance and passes after the budgets were separated. Mixed-scope T2b and other native tool protocols retain their own mandatory acceptance gates.

## SG-39 executed gates — Combined Chat guard scopes

The [scoped contract](streaming-safeguards-chat-tools.md#t2b-mixed-messages-and-toolinput-scopes) and [implementation evidence](streaming-safeguards-implementation.md#sg-39--combined-chat-message-and-tool-guard-scopes) record exact scope and commands. Combined scopes retain original guard indices and one global outcome. Regression coverage distinguishes cross-scope absent stages from a globally settled guard, tests both directions of cutoff-to-empty, message-specific reasoning admission, shared-event projection, sparse opposite choice completion, signed future rejection precedence and actual pending-work cancellation/resumption. Original/final byte measurements prove the combined-overlay fixture fits final B despite an intermediate above B. Tool-only all-five-rule B1024 remains an explicit compatibility control. These are local gates; other native tools and broader protocol/helper goals remain open.


## SG-40 executed gates — Buffered native Responses tool input

The [native tool contract](streaming-safeguards-responses-tools.md) and [implementation evidence](streaming-safeguards-implementation.md#sg-40--buffered-native-responses-tool-input) record scope, commands and final counts. Authored decoded-leaf/function and native-plaintext/custom oracles compare all five built-ins/actions, while all-copy assertions inspect added/delta accumulation and each scalar done, item, progress and terminal representation. Escaped-email fixtures cover every valid UTF-8 split; numeric lexemes are compared as bytes. Independent native positional visitation includes annotated messages between tool calls.

Signature tests cover direct aliases/encoded IDs, before/after carriers, duplicate IDs, invisible reasoning and multiple expanded nested blocks. Actual Responses-to-Gemini request conversion establishes the expected target. The final response's replay order is authoritative; this does not certify identical association for every earlier progress snapshot. Native H1/H2 tests verify delayed headers, configured rejection and complete tool copies; actual Chat-to-Responses conversion preserves its empty message and generated identity. Error/trailer/cancellation tests require true EOF and forbid false outcomes. Guard shrink followed by a messages-only remote expansion exercises canonical staging independently of the final size bound. New tests establish logical limits, not allocator or hard CPU bounds. Incremental native tools retain a separate terminal-signature-fence gate.


## SG-41 executed gates — Enabled native Responses tool input

The [native tool contract](streaming-safeguards-responses-tools.md#n2-implementation-enabled-native-tool-scopes) and [implementation evidence](streaming-safeguards-implementation.md#sg-41--enabled-native-responses-tool-input) record the admitted capability and commands. Ten [runtime tests](../crates/agentgateway/src/llm/tests/streaming_responses_tools_tests.rs), sixteen [HTTP cases](../crates/agentgateway/tests/tests/llm_streaming_responses_tools.rs), seven [adapter invariants](../crates/agentgateway/src/llm/policy/streaming_responses_tools/tests.rs), [pending cancellation](../crates/agentgateway/src/llm/policy/streaming_guardrails/responses_tool_lifecycle_tests.rs) and [EOF quota](../crates/agentgateway/src/llm/policy/streaming_committed_chat/responses_tool_tests.rs) establish N2.

Require item closure rather than parseable prefixes or scalar argument completion. Demonstrate unchanged-call progress and semantic-Mask terminal withholding, late direct/nested signature promotion after leaf retirement and suppression, both scope orders, exact every-copy replay, five built-ins/actions, strict decoded leaves and original numeric/no-op roots. Cancel during observed Card drain or Phone row work; length alone is not pending-work evidence. Verify true EOF/error/trailers and native H1/H2 error delivery.

Budget witnesses must reach the intended resource: measure original/intermediate/final event sizes, leave piece-count headroom, and compare both tool orders with Buffered under whole/bytewise transport. Shared history uses actual concurrent owners in both directions, exact internal diagnostics, and a generous-limit positive control. A tool-first arrival order alone does not establish retained tool archive during later message projection. Final local gate: **5,687 passed, 0 failed, 7 ignored**; limitations are in the linked evidence.

## RT1 — Realtime containment execution

RT1 closes existing-path request-mutation, fragmented-message, response-copy and writer-lifetime defects (SG-42–SG-45). Its [contract](streaming-safeguards-realtime.md) keeps RT2 verified response release and ordered verdict settlement explicitly open. Explicit YAML `streaming: Buffered` remains supported for its admitted HTTP protocols; Realtime does not gain Buffered execution or response Mask.

| Layer | Regression evidence |
| --- | --- |
| Complete message decoder | Four [decoder tests](../crates/agentgateway/src/parse/websocket/message.rs): every transport cut, mid-payload progress, fragmented UTF-8 with interleaved Ping, mask/continuation/control errors, truncated EOF, and raw-header exhaustion by empty fragments. |
| Response state | Five [ledger tests](../crates/agentgateway/src/parse/websocket/realtime_response.rs): completed text retirement and full-copy reinspection, FIFO release endpoints, unbound blocked identity gaining a targeted cancellation without a second intervention, held prefix reconciliation, and initially absent audio transcript. |
| Actual duplex peers | Nineteen [socket tests](../crates/agentgateway/src/parse/websocket/realtime_tests.rs) use an independent peer frame decoder. They assert actual upstream masks for all five built-ins, field boundaries/scopes/order, exact unchanged wire, strict JSON and buffer failures, response/channel isolation, every blocked terminal copy, residual/final-only inspection, precise cancellation, pending remote cancellation, audio exclusions, later copy reinspection, and saturated-output teardown. |
| Remote request decisions | Local HTTP Webhook fixtures exercise valid mutation, changed message count/roles, duplicate/malformed/oversized responses, genuine HTTP 503 FailOpen, and local invalid-backend failure. Malformed mapping must neither forward original request content nor log Mask. One [moderation coverage test](../crates/agentgateway/src/llm/policy/moderation.rs) requires exactly one result per submitted field in the bounded path. |
| Gateway HTTP upgrade | Ten [real HTTP 101 cases](../crates/agentgateway/tests/tests/llm_realtime.rs): request Mask/Audit/Reject/Disabled, targeted response cancellation and terminal-copy suppression, selected upgrade headers reaching Webhook, and four compression negotiation controls. Enabled protected upgrades strip the extension offer; Disabled/unguarded preserve it; unsolicited extensions fail before downstream 101 without a guard verdict. |

Local final-source validation (2027-01-01, Mac local time):

| Command / gate | Result |
| --- | --- |
| `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast` | **5,726 passed, 0 failed, 7 ignored, 19 harnesses**; 39 additional regression cases. Passed again after lint-only cleanup. |
| `cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields` | Passed with warnings denied. |
| `cargo fmt --check -- --config imports_granularity=Module,group_imports=StdExternalCrate,normalize_comments=true` | Passed. |
| `cargo run --locked --profile ci -p xtask -- schema` | Passed; no generated schema diff. |
| Final source identity | Rust 1.100.0 explicitly selected; recorded hashes cover 691 Rust/manifest files. Final hashes matched after all gates; no Rust/manifest drift. |

Local artifacts: `/tmp/streaming-safeguards-rt1-final-tests.log`, `/tmp/streaming-safeguards-rt1-clippy-final.log`, `/tmp/streaming-safeguards-rt1-fmt-final.log`, `/tmp/streaming-safeguards-rt1-schema.log` and `/tmp/streaming-safeguards-rt1-final-source.json`. GitHub CI and deployment are separate evidence.

These tests establish the exercised wire and lifecycle behavior. They do not establish live-provider compatibility, audio privacy, exhaustive RFC close-status validation, historical byte equality after retirement, hard RSS/CPU ceilings, or safe legacy-window release. A prior actual window Allow can remain in telemetry after a later protocol failure; zero-inspection failures must not invent an Allow. Optional PostgreSQL/Keycloak and live-cloud prerequisites were not enabled. This stage changes no UI source or public schema, and no new browser/deployment result is claimed.


## RT2 acceptance evidence

**Locally validated.** Tests exercise the production Realtime owner with actual WebSocket framing and an independently authored complete-policy oracle. Each response part/transcript remains an independent Messages field in the oracle.

- [Runtime/duplex tests](../crates/agentgateway/src/parse/websocket/realtime_incremental_tests.rs): all five detectors/actions and scalar cuts; all 25 ordered Mask pairs; transport cuts/UTF-8 fragmentation; per-step privacy and early sanitized progress; every covered copy; configured future-guard precedence; independent channels; exact unchanged wire; bounded connection logs and per-scope metrics; valid partial terminal statuses versus failed/disconnected operations; long marker continuation; actual pending Card/Phone cancellation; and ready-task scheduling during a large simple event.
- [HTTP 101 cases](../crates/agentgateway/tests/tests/llm_realtime_incremental.rs): provider-paused early Mask delivery, targeted cancellation with the correct winner, final-only/retrieval/transcript copies, unchanged Disabled behavior, and actual backend-only/replacement/Disabled/empty policy selection and extension negotiation.
- Shared evidence and concrete facade invariants cover partial outcomes, immutable-Mask behavior preserved for existing HTTP consumers, marker ownership, metadata/cardinality boundaries and unsupported immutable metadata.
- Resource fixtures use real framed events and positive controls: aggregate active histories, terminal history retirement, atomic final event growth/shrink, discarded-batch evidence, and prepared output ownership. These are logical component/fairness checks, not hard RSS or wall-clock guarantees.

Keep the existing RT1 request, framing, compression and backpressure regressions. UI coverage asserts both the new Realtime description and its explicit audio limitation while retaining Buffered controls. Final broad Rust, lint, format, schema and browser results belong to the matching source snapshot in the implementation record; an early exploratory selector is not the final gate.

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

## Separate token-restoration integration results

The required shared-helper integration was implemented and verified on isolated `feat/streaming-safeguards-token-integration`, combining this branch at `419d0bf8` with tokenization `b4d7cea0`. See the [pinned integration contract and evidence](https://github.com/luxms/agentgateway/blob/4114d196/architecture/streaming-safeguards-token-integration.md). That branch contains merge/admission compatibility [81976909](https://github.com/luxms/agentgateway/commit/81976909), shared replay helper adoption and combined regressions [950878bb](https://github.com/luxms/agentgateway/commit/950878bb), and evidence `4114d196`. That checkpoint kept tokenization isolated. The current [recognizer revision](recognizers.md) includes the combined baseline while preserving the existing upstream-backed branch.

The combined final snapshot passed **5,828 Rust tests, zero failed, seven ignored across 19 harnesses**, Clippy with warnings denied, repository formatting, schema generation, UI lint/typecheck/Biome/**55 unit tests**, **146 browser tests**, and production build. All **698 Rust/manifest hashes** matched after the gates. The added 15 HTTP cases and two unit tests exercise real issued-token splits, Unicode transport cuts, guard ordering, all existing restoration fields, progressive versus Buffered delivery, combined pipeline cancellation and restored-output limits. These combined-branch results are separate from the safeguards-only RT2 results above.

Buffered restoration processes sanitized replay inside its existing deadline/output bound and retains trailers separately; restoration still follows response guards. A shared SSE rewrite helper removes duplicate framing logic without merging recognition and restoration engines. Integration-only review IDs INT-01/02 are documented on that branch, distinct from the SG fixes proposed by this PR. Inherited incremental-restoration trailer, signed-stream, EOF-completion and transient-allocation limitations are explicitly retained; no all-API tokenization or deployment guarantee is claimed. Local fixtures, optional-environment skips and UI tool-version differences are recorded in the integration evidence.

This completes the scoped helper-compatibility task. Unadvertised protocol/tool/audio capabilities, arbitrary incremental custom/remote guarantees and recognizer accuracy remain follow-up work; the documented admitted cells and explicit Buffered mode are the delivered scope. No upstream publication, main/dranik merge, deployment or production configuration change occurred.

# Incremental built-in response inspection

> [!IMPORTANT]
> The incremental capabilities on `feat/streaming-safeguards` are **ordered messages guards containing the reviewed built-in Mask, Reject or Audit rules, on streamed Chat Completions, native Responses and native Messages**. Chat policies containing any Mask cover content/refusal; probe-only policies also cover simple reasoning text fields. Native Responses covers output text, refusal, reasoning text and summaries under its [separate copy/metadata contract](streaming-safeguards-responses.md). SG-31 passed the local full-suite gates recorded in the implementation evidence. Native Messages uses independent text/thinking blocks under its [native contract](streaming-safeguards-messages.md); SG-33 passed the local gates recorded in the implementation evidence. Custom regex and remote guards remain outside this guarantee; unsupported Mask combinations are rejected. The [implementation plan](streaming-safeguards-implementation.md) records validation, environmental limits and remaining stages.

## Configuration and selection

Use the existing YAML setting `llm.policies.guardrails.streaming: Enabled` with messages-scope response guards. One or more built-in guards are supported, preserving configured guard order. YAML `action: audit` reports findings without changing content or blocking later guards. YAML `action: reject` supports any nonempty combination of YAML `builtin: ssn`, `builtin: caSin`, `builtin: creditCard`, `builtin: email` and `builtin: phoneNumber` rules. YAML `action: mask` supports the same built-ins in their raw configured order, including duplicates. Each Mask rule inspects the preceding rule's transformed text; the default regex action remains Mask:

```yaml
llm:
  policies:
    guardrails:
      streaming: Enabled
      response:
      - scope: [messages]
        regex:
          action: reject
          rules:
          - builtin: ssn
          - builtin: caSin
          - builtin: creditCard
          - builtin: email
          - builtin: phoneNumber
  models:
  - name: example
    provider: openAI
```

Mask sequences retain order and duplicates; see the [ordered Mask contract](streaming-safeguards-ordered-masks.md). For example, SSN then Email turns `123456789@example.com` into `<SSN>@example.com`; reversing the order produces `<EMAIL_ADDRESS>`. The UI saves selected detector order and preserves existing raw sequences.

Chat Reject sets share one guard outcome and deduplicate repeated detector selections; see the [composition contract](streaming-safeguards-reject-sets.md). Native Responses and Messages use the ordered sequence engine for every admitted built-in policy, charging raw stages including duplicates; they do not claim Chat's detector sharing optimization. Phone retains its [whole-candidate contract](streaming-safeguards-phone.md). No additional setting or default change is introduced.

Configure provider credentials and a model for your installation. The same existing fields are available through attached AI policies' `promptGuard`. In the dashboard, select **Enabled** under **LLM Guardrails → Edit streaming inspection**, then configure the response guard. The server selects execution from the complete effective policy and client operation before provider dispatch.

The client must request streamed Chat Completions, Responses or Messages. A provider translated into the selected client format is eligible. Native Messages covers the Anthropic/Vertex path; this is not certification of Gemini or Realtime output. Ordinary non-streaming guards retain their complete-response behavior. No new timeout or public mode is required for this incremental capability. Existing request/body/idle timeout settings still apply.

Global and model guard lists are additive; mode precedence remains `Buffered > Enabled > Disabled`. Capability selection examines the entire effective list. Additional messages guards using the five built-ins retain the reviewed path; adding rules within one guard does not add evaluator outcomes. Unsupported Mask combinations are rejected rather than sent through legacy windows. Custom/remote Enabled Reject/Audit policies retain documented legacy-window limitations during the staged migration. Non-message response scopes remain unsupported. The implementation never switches a selected incremental operation back to windows after a parsing, shape or budget failure.

> [!NOTE]
> [Buffered](streaming-safeguards-buffered.md) remains an explicit option for complete-response inspection, including arbitrary local regexes and masking. It is never selected automatically because incremental inspection fails. Only explicitly admitted incremental combinations have progressive-release guarantees. Even with incremental regex matching, a rule that depends on the end of the response may withhold all content; arbitrary regexes are not automatically eligible for progressive release.

## What is inspected and released

For Chat, choice indices are explicit. Each choice's `content`, `refusal`, `reasoning` and `reasoning_content` is a separate text channel. Text from independent choices or fields cannot form a synthetic identifier. Reject may inspect signed reasoning because it does not rewrite it. Mask protects only `content` and `refusal`; any nonempty `reasoning` or `reasoning_content` terminates that operation before its event is released. A signature may arrive later, so the engine cannot safely decide that earlier reasoning is unsigned. Empty/null reasoning remains unchanged. Streaming client APIs other than Chat Completions, Responses and Messages, including Realtime, are rejected before provider dispatch when the Enabled Mask policy applies. Tool payloads and vendor metadata are outside the messages scope and remain uninspected.

For native Responses, original item/part identities distinguish output text, refusal, reasoning text and summary channels. Repeated done/part/item/terminal copies reuse previously inspected text; only a genuinely new suffix enters the detector pipeline. Every copy is rewritten consistently. Known annotated/encrypted fields may pass unchanged when no Mask match occurs; a match that would alter them selects the configured Reject with original guard priority. Metadata arriving after a changed prefix was prepared terminates with an explicit native error before the incompatible metadata or successful terminal is released. That error finishes HTTP normally while the managed body's observers record the inspection failure; earlier safe prefixes cannot be recalled. This incremental prefix-then-error contract differs from Buffered's pre-header decision. See the [native contract](streaming-safeguards-responses.md) for exclusions and completion rules.

For native Messages, original block indices distinguish text and visible thinking channels. Block stops finish only the corresponding channel, allowing unresolved final candidates to be checked before the entire message ends. Signed thinking and cited text may pass unchanged; Mask matches on known immutable text use configured rejection semantics. A signature or citation discovered after changed text was prepared terminates inspection with a native error before incompatible metadata or a success terminal is released. Tool inputs and redacted thinking remain outside messages scope. The incremental ledger retains metadata, checked source offsets and changed-channel flags rather than complete text history; released ordinary text can exceed the pending-response budget. Metadata, block counts, pending text and serialized projections remain bounded. See the [Messages contract](streaming-safeguards-messages.md) for lifecycle and supported conversion evidence.

The engine selects the detector explicitly. Finite detectors use the stored patterns; email uses a dedicated state machine reviewed against its centralized pattern. The phone integration uses the original candidate regex and the same resumable whole-candidate evaluator as complete recognition. Detector selection never depends on the input text.

| YAML `builtin` setting | UI detector | Existing patterns | Mask marker |
| --- | --- | --- | --- |
| `ssn` | SSN | Five ASCII patterns, 9–11 bytes, with Unicode word boundaries. | `<SSN>` |
| `caSin` | CA SIN | Nine ASCII digits, or three groups separated by single hyphens/spaces (including mixed separators), with Unicode word boundaries. | `<CA_SIN>` |
| `creditCard` | Credit Card | Existing variable-length patterns and ASCII Luhn validation; raw regex matches use Unicode digits. | `<CREDIT_CARD>` |
| `email` | Email | Existing unbounded ASCII local/domain pattern, without word boundaries or address-length restrictions. | `<EMAIL_ADDRESS>` |
| `phoneNumber` | Phone | Existing bounded raw-candidate regex, whole-candidate selection and regional phone validation. | `<PHONE_NUMBER>` |

> [!IMPORTANT]
> Current Canadian SIN recognition has **no checksum validation**. This increment preserves that behavior, including matches such as `123456789` and `000-000-000`. Streaming correctness does not establish real-world identifier validity or improve detector accuracy. SSN issuance/number validation is also unchanged.

To select SIN in the example above, set the sole rule to YAML `builtin: caSin`; choose YAML `action: mask` to replace matches with `<CA_SIN>`. For cards, use YAML `builtin: creditCard`, producing `<CREDIT_CARD>` with Mask. Current card patterns and checksum behavior are preserved; this is not an expansion of accepted card brands or lengths. Adding SSN and SIN to the same Reject guard is supported. Ordered built-in Mask rules within that same guard are supported. Custom Mask rules require an explicit supported Buffered configuration; custom/remote Reject/Audit policies retain legacy-window limitations. Separate built-in guards, including mixed actions, use the ordered contract below.

For each finite-detector channel the engine retains unresolved text and its actual preceding Unicode scalar. A match at the temporary end of an available delta remains provisional. A following letter, digit, underscore, combining mark or joiner can change the boundary decision. A genuine choice finish or `[DONE]` supplies a real end of text; transport EOF without semantic completion does not.

For SSN and SIN, the usual width-based commitment frontier is a UTF-8 boundary at or before `observed_end - 11`. An actual `>` can advance commitment through that character because neither stored pattern can span it. Every possible match starting before the chosen frontier already has its complete body and real right context; suffixes after the delimiter remain provisional. The same regex engine sees the true left context through an offset-aware search. Reject candidate state retains at most 18 bytes including UTF-8 alignment and the preceding scalar. Mask additionally retreats the cut if a finalized match would cross it, and publishes only whole edits before the cut. Overlapping matches are coalesced, so the recognizer’s duplicate SSN patterns produce one replacement. Mask unresolved text and edit state have explicit working budgets rather than relying on the Reject tail bound.

Credit cards require a different commitment rule because validation follows greedy, non-overlapping regex matching. Raw candidates can reach **68 UTF-8 bytes** (one ASCII prefix digit, sixteen four-byte Unicode digits and three separators), although checksum-accepted ASCII candidates are at most 20 bytes. A checksum-invalid raw match still advances that pattern's iterator; dropping it can invent a later match. For example, the original recognizer chooses an invalid prefix in `4000 4000 4000 4000 4008`, which suppresses the overlapping valid suffix.

Card inspection computes a stable-start frontier at a UTF-8 boundary at or before `observed_end - 68`. Each stored pattern keeps its own original-source search cursor. A raw match is settled when its start is strictly before this frontier; its full maximum width and true right context are available. The pattern cursor advances to the raw end before Luhn validation, so checksum-invalid matches remain skipped even after their text is compacted. All patterns settle their earlier starts before the source frontier advances. Genuine channel completion finalizes the remainder.

Reject stops at a settled accepted match. Mask merges newly accepted overlapping spans into the last retained component and keeps that component's original start. It can release the first marker and suppress later covered pieces while the component continues growing. Future matches start at or after the published frontier and cannot change coverage before it. The component retires only when its end is both released and behind the stable frontier. Adjacent components remain distinct; extending an existing one uses no additional component slot.

A repeated list such as `4111-1111-1111-1111 ` also matches the current Diners pattern across cards. The complete recognizer coalesces those valid overlaps into one replacement, and incremental output now preserves that one-marker result while streaming the list. Long invalid raw-match chains can also be compacted without inventing previously suppressed matches. These improvements preserve existing recognition; they do not broaden card brands or validity rules.

After a scan commits its frontier, retained card text is at most 75 logical bytes: 68 candidate bytes, at most three bytes of UTF-8 alignment and one preceding scalar of up to four bytes. Five source cursors preserve per-pattern iteration. A connected component occupies one source interval regardless of its total length. This is not a process-RSS bound, and event, channel, component and output limits still apply.

Email uses a different commitment rule because its pattern has unbounded local and domain runs. The state machine stores offsets and phases, not an ever-growing string. An unresolved local part or initial domain cannot be released: more input may turn it into an email. Once the first domain dot has a following label character, the existing pattern already has an irrevocable match. Reject can stop immediately. Mask can emit `<EMAIL_ADDRESS>` and extend the same source component as the domain grows. An unmatched trailing dot stays unresolved until another character or genuine completion determines its meaning.

The component remains open even after all its currently covered bytes have been released. A later domain extension must not emit another marker. After closure, searching resumes at the complete regex match's actual end, preserving nonoverlap and failed-candidate fallback. For example, `a@b@c.d` matches `b@c.d`, while `a@b.c@d.e` matches only `a@b.c`. In `a@b.c.@d.e`, the pending dot becomes the next local part and the two matches remain separate. These behaviors preserve the current simplified regex; they are not claims of RFC email-address validation.

> [!IMPORTANT]
> Email Mask uses the fixed `<EMAIL_ADDRESS>` label. It is one-way masking, not reversible email-token restoration. Use YAML `builtin: email` with `action: mask` for this behavior. A long unresolved candidate can exhaust the configured response buffer budget and terminate inspection without releasing its prefix; no address-length truncation or automatic Buffered fallback occurs.

Phone’s implementation retains a conservative 1026-byte raw-candidate horizon. Its regex consumes a leading non-digit scalar, except at genuine source start, and raw candidates remain consumed even if regional validation fails. The scanner preserves that full-match cursor across compaction; it keeps the real preceding scalar without introducing a synthetic `^`. It settles raw starts strictly before the proven cutoff, or at genuine completion. An actual `>` may raise that raw cutoff to its own position while privacy commitment includes the delimiter. The saved cursor can remain on the released `>` to recognize a following phone; the following run is not thereby finalized. The shared whole-candidate evaluator must finish all rows before its original-source spans are committed. It evaluates owned candidates at local base zero and maps results with checked offsets. See the [phone proof and acceptance gates](streaming-safeguards-phone.md).

Original SSE events remain ordered. An event can be released only when all its protected text ranges are committed. The engine releases the consecutive ready prefix; another choice, usage record or SSE control cannot overtake a blocked event. Harmless text can reach the client before provider completion. One idle channel may hold later events, and exhausting the pending-state budget fails the stream rather than releasing unresolved text.

For Mask, edits use original-source byte offsets. A match split across deltas becomes one detector-specific marker (`<SSN>`, `<CA_SIN>`, `<CREDIT_CARD>`, `<EMAIL_ADDRESS>`, or `<PHONE_NUMBER>`) in the field containing its first byte; later covered fragments are removed. Surrounding text is preserved, and neither empty deltas nor post-replacement lengths can shift the edit. Changed JSON is serialized through the same bounded writer and SSE data-line rewriter as Buffered. Original wire offsets remain independent of the replacement length.

No unchanged event is reserialized: unchanged JSON, comments, SSE controls, multiline data, BOM and line endings retain their bytes. `[DONE]` stays held until framing and EOF validation succeed. Trailers follow the final released data.

## Failures and lifecycle

A finalized Reject match suppresses further client output. A singleton or first configured Reject can settle immediately; a later guard may wait for earlier guard outcomes as described in SG-23–SG-25 below. Once settled, it discards held originals and emits the existing guardrail error event. The configured rejection body, including `rejection.bodyExpression`, remains supported. Once HTTP headers have been returned, the gateway cannot change them to the configured rejection status; this is a stream error rather than an atomic complete-response rejection. Harmless text already released remains visible.

Malformed/truncated SSE, duplicate decoded JSON keys, invalid choice identity, conflicting stable metadata, content after completion and unsupported protected representations terminate inspection. Unsupported representations include content arrays, audio, reasoning-detail items, message snapshots and token log-probability copies. The shared Chat classifier has the same accepted input set as Buffered; invalid model/service-tier/role types are rejected earlier, before incremental release.

Parser, representation, budget and upstream errors are not detector matches and do not produce a regex Reject verdict. The original singleton path records Allow only after nonempty inspection and valid termination, and Mask only after a replacement is prepared. Grouped SG-23–SG-25 paths record every visited outcome at valid completion, including Allows for valid empty content; rejection publishes only after configured precedence settles. On cancellation/error, grouped paths do not invent Allows or provisional Rejects: SG-24 retains prepared Masks, while SG-25 retains reachable positive Audits and prepared Masks as specified by its contract. A later framing/resource error remains a separate failure and never replays originals. Existing provider usage accounting remains separate and may occur before the final guard outcome.

## Resource bounds

The effective response buffer limit `B` bounds each SSE event through the existing decoder. The shared transport wrapper retains at most `4 * B + 8` raw bytes; one received upstream frame is separately held by reference. This is not a bound on upstream frame allocation or process RSS. Chat does not impose a total-response-size limit through this buffer. Native Responses additionally bounds retained original semantic text and transformed semantic text separately by `B`, because future snapshots must be reconciled exactly. Native wire output can exceed `B` through repeated released copies, but genuinely growing semantic text can exhaust either archive after some safe output was delivered.

The incremental engine separately limits pending event records, lifetime choices and outstanding field associations to `max(1, B / 64)`. Singleton/Reject-set paths limit channels to `max(1, B / (96 * N))`, where `N` is the distinct detector count (one for singleton Mask). Ordered/grouped paths instead charge raw stages, including duplicates, and their central guard ledgers before channel allocation. SG-25 reserves `96 * G` nominal ledger bytes and `96 * S` per channel for `G` guards and `S` raw stages, rejecting a budget that cannot admit one channel; see its [contract](streaming-safeguards-mixed-guards.md). These are admission charges, not heap-size measurements. Stable metadata, role/signature metadata, finish reasons and the current usage snapshot share a bounded encoded-byte accounting budget of `B`, checked before retaining another copy. Finished choice identities remain bounded and cannot be reopened.

Text processing advances in UTF-8-aligned portions of at most 4 KiB. The single shared scheduler yields after its work quota; ready queues and terminal channel completion are drained in bounded steps. JSON parsing and changed-event serialization remain synchronous within event/output budgets; the 4 KiB quantum applies to semantic scanning, not a hard CPU deadline for the entire poll. Each prepared release visits at most 32 ready records and advances a per-channel edit cursor rather than rescanning previously consumed edits. Committed events and field associations are retired, allowing safe Chat responses much longer than `B` without retaining the full response. Native Responses retires these records too, but retains its separately bounded semantic archives for future copy validation.

For cards, each resumable scan step consumes at most the raw-candidate work allowance, independently of free retained-component slots. Raw matches count before checksum filtering and overlap coalescing, including invalid matches. One source-ordered walker retains each pattern's cursor and resumes delimiter/EOF bursts without increasing the allowance. Only new disjoint components consume retained edit slots; extensions keep the existing slot. Source, component and output exhaustion remain errors. The strict direct scanner helper can still reject a request to finish all raw work in a single insufficient quota; the gateway runtime drains that work in bounded steps.

Mask additionally bounds retained decoded JSON source charges to `4 * B + 8`, retained field records and source edits to `max(1, B / 64)`, changed JSON and projected field output per event to `B`, and each prepared wire prefix (including unchanged controls) to `4 * B + 8`. Finite scan-context and possible retained-tail copies share the remaining working-text budget before allocation; the phone workspace has the separate derived allowance described below. SSN/SIN candidate-span caps apply before overlap coalescing. Card raw work is bounded per resumed step, while actual retained component capacity remains independently enforced. These are logical component budgets, not a promise about `serde_json::Value` heap size or process RSS. Committed field/edit records retire after their original source ranges have been released and their component has closed. Email components remain open at the current domain end until continuation or completion settles them; finish-only events also retire closed components.

Email charges the original unresolved byte count against the aggregate working budget even though its scanner holds offsets only. A scalar that resolves a candidate already at the limit may commit it; an extension that leaves too many bytes unresolved fails. Once a valid domain is established, scanner state stays bounded and its mask component occupies one interval. Event ordering can still retain whole events or block other channels.

Email extensions and new components share a bounded per-step update list; repeated extensions of the same source start coalesce. A batch reserves one update for an already active candidate, then uses the five-byte minimum complete match to bound further work. This update quota is independent of available retained-component slots, allowing an existing component to extend at a full slot quota. Genuine disjoint-component, event and output limits remain enforced.

The phone integration charges aggregate retained source against `B`, including predecessor context. UTF-8-aligned input steps are at most 4096 bytes and the remaining source capacity. A single active pending candidate uses an additional derived `MAX_PHONE_WORK_BYTES` logical workspace, checked before allocation from the existing regex’s maximum candidate dimensions. Its charge includes owned text, word/score/choice slots, tentative result strings and result/range vectors; it excludes allocator capacity, parser internals and RSS. This separate allowance prevents copied future source from spuriously exhausting evaluator space when provider deltas are larger. No new configuration minimum or public setting is added.

The phone scheduler drains pending work before another field/channel can start. Each actual DP row makes the shared body wake and yield immediately, including rows processed during choice completion, DONE and EOF draining; finalized Reject can terminate immediately. Candidate setup is a separate bounded step; the final-row step also counts and reconstructs results. Cold library initialization remains non-preemptible. The boxed phone state and separately boxed pending Card context keep their larger storage out of other detector states. Actual-body tests verify row counts through terminal draining and cancellation; scanner/body tests cover source and workspace accounting.

> [!NOTE]
> SG-20 applies the existing temporary-copy allowance to singleton SSN/SIN Reject at append and finish. Large valid deltas are scanned in smaller UTF-8-aligned portions; allocation checks do not turn a transport boundary into a semantic ending. Aggregate retained source and reserved scan-context/replacement-tail copies stay within the logical working budget. This is component accounting, not a process-RSS bound.

## Multiple Reject detectors

Each selected detector reads the same original channel text. Release waits for the minimum committed frontier, so a faster finite scanner cannot expose an unresolved email or phone prefix. Synchronized UTF-8-aligned rounds prevent one scanner from holding future text while another still needs earlier source. Duplicate Reject rules execute once; user rule order does not change this single guard's final rejection/CEL body or recorded outcome.

All member source retention shares `B`; it is not multiplied by the number of rules. The scheduler reserves finite context/tail copies before a bulk round, then uses one-scalar actual-budget checks when the conservative bulk allowance is too small. Finite temporary checks apply at both append and finish. Card scans and Phone evaluations use the same pending-member scheduler. Each member finishes before the next starts, including at EOF; at most one actual Phone row runs per poll. The [composition contract](streaming-safeguards-reject-sets.md) gives the bound and acceptance tests. This does not compose multiple guard outcomes or sequential masks.

## Review and tests

The release gate compares incremental results with the unchanged complete selected recognizer and the Buffered path. It includes every supported identifier delta cut and HTTP byte split, Unicode left/right contexts, provisional ends, interleaved choices and fields, exact unchanged wire, progressive HTTP delivery, head-of-line retention, explicit budgets, terminal errors, cancellation and truthful guard outcomes. Phone additionally has complete-candidate oracle, true-prefix/compaction, workspace accounting and actual one-row-per-poll tests through terminal and cancellation paths. Mixed Mask/Reject/Audit composition, reasoning masking and additional native protocols retain separate gates. Separate pure Mask guards are covered by [SG-24](streaming-safeguards-mask-guards.md).


## Ordered Mask resources and limits

Multiple built-in Mask rules use the same body/parser and each existing singleton scanner. Field owners and end barriers carry output through the stages; a field barrier does not finish a detector. Shared bytes, fragment/barrier counts and edit counts apply across stages and channels. Raw duplicate rules count toward checked stage metadata before scanner allocation. A single-rule policy retains its existing path.

Source slabs are copied in portions of at most 4,096 bytes. Later stages slice them or use static marker bytes. The global fragment count bounds retained slab backing by that count times 4,096 (sharing only reduces it); logical text bytes and allocator/RSS measurements are different quantities. Pending Card projection preserves replacement-tail headroom and can defer without mutation until the same scan drains. Only one Phone/Card operation is pending, and each actual Phone row still yields.

SG-22 does not add multiple-guard verdict precedence, reasoning masks, custom/remote mutation, additional native protocols or reversible email-token restoration. Buffered stays an explicit YAML/UI mode; no failure selects it automatically.


## Multiple Reject guards and verdict timing

Multiple messages-scope guards containing only the reviewed built-in Reject rules share scanner work but keep configured guard order, rejection bodies and separate log entries. See the [multiple-guard contract](streaming-safeguards-multiple-guards.md). If a later Email guard finds a match before an earlier SSN guard, the response is known to be rejectable but the winning rejection is not yet settled: a later SSN must still select the earlier configured guard.

The gateway stops releasing content after that tentative finding and discards output it will never send. It continues bounded inspection only for earlier guards that can affect the decision. This is not full-response buffering or an automatic switch to YAML `streaming: Buffered`. An earlier positive finding can settle immediately; earlier negative findings can require completion of all protected channels. An endless upstream may therefore leave the selected verdict pending; existing optional request/backend timeouts and client cancellation still apply, with no new default deadline.

Only a settled winner or valid successful completion publishes ordered per-guard results. Errors or cancellation during precedence scanning do not fabricate a final rejection. Valid empty completion records Allow for each configured guard, matching complete evaluation; the existing singleton empty-stream behavior is unchanged. Raw duplicate guards count toward runtime metadata limits even when their scanners are shared. Guard conditions, discarded wire and required detector candidates remain subject to explicit component budgets.

Separate Mask guards, mixed Mask/Reject/Audit chains, custom/remote guards and additional native protocols remain outside this new multiple-Reject capability. Complete/Buffered ordering tests for those combinations are reference evidence, not incremental admission.


## Separate pure Mask guards (SG-24)

Multiple messages guards containing only built-in Mask rules share the existing ordered pipeline, retaining raw rule order, duplicates and guard boundaries. The [guard outcome contract](streaming-safeguards-mask-guards.md) separates semantic hits from successfully prepared output: valid completion records every configured outcome; cancellation/error records only factual prepared Masks, before logging owners finalize. Mixed actions have the separate SG-25 contract below; Buffered stays explicit. The current telemetry schema has no configured guard index or partial-result flag, so sparse entries do not identify omitted positions.


## Mixed built-in guards and Audit (SG-25)

The [mixed-guard contract](streaming-safeguards-mixed-guards.md) extends the same tagged pipeline to Mask, Reject and Audit sequences, including singleton and pure Audit. Each guard sees preceding masks. Email Mask followed by Email Reject allows the replacement marker; reversing those guards rejects the original email. Audit observes the same transformed view without mutating it.

A later Reject immediately suppresses further client output, but its result waits until every preceding guard outcome is final. An earlier positive Mask/Audit is final; an earlier negative outcome can require valid complete EOF. Earlier Reject findings retain configured priority. The gateway drains only the necessary prefix, with bounded retained state. A positive Audit retires its scanners across channels while later guards continue processing unchanged text.

On valid completion or settled rejection, logs contain exactly the visited configured prefix. On cancellation/error, the new mixed/Audit path records positive Audits and successfully prepared Masks strictly before the first configured Reject. It does not invent Allows or provisional Rejects. The existing telemetry schema does not identify missing guard positions or mark partial completion.

Any Mask limits the operation to content/refusal; nonempty reasoning fails explicitly. Probe-only policies retain simple reasoning fields. This extension does not advertise tools, copied terminal snapshots or other native protocols. Validation evidence belongs in the implementation plan.

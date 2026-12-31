# Chat tool arguments: bounded reference and incremental follow-up

> [!IMPORTANT]
> T1 is implemented, independently source-reviewed and locally validated as SG-37; see the [implementation evidence](streaming-safeguards-implementation.md#sg-37--explicit-buffered-chat-tool-arguments). It adds explicit Buffered inspection of decoded Chat function arguments. T2 incremental tool inspection remains required. Buffered remains an explicit choice, with no automatic fallback. The broader S5/S6 tools, Realtime, token-restoration and accuracy work remains open.

## Scope and semantic distinction

The initial client operation is streamed Chat Completions with function calls at `choices[].delta.tool_calls[].function.arguments`. A guard selecting `toolInput` must be a local Regex guard, including built-ins; `messages` may also be selected. A list may contain existing messages-only remote guards before or after these guards. Preserve one shared ordered response-guard loop, original configured guard indices, rejection precedence and mutation visibility. Do not admit remote ToolInput merely because that remote kind already supports Buffered messages. Response webhooks retain their messages-only scope restriction.

This is a new decoded-value contract. The ordinary complete Chat and request visitors in `crates/llm/src/types/completions.rs` pass argument strings to `types::visit_json_at`, which treats a bare string as one opaque text value. The existing `ContentScope::ToolInput` documentation warns that raw-string masking can create invalid JSON. Those existing operations remain unchanged. Previously rejected streamed ToolInput policies become eligible only for the reviewed operation; default scope remains messages.

T1 requires exactly one strict JSON **value** as assembled function arguments, within the existing serde JSON numeric and recursion acceptance limits. Objects, arrays, strings, numbers, booleans and null are admitted roots; preserve the original root type. This does not execute tools or validate their parameter schemas. Empty or absent arguments are not invented as `{}`. A valid empty object, empty array or nonstring scalar has no inspected text and remains a valid call.

Decode once and visit string **values** recursively. Keys, function names, IDs, numbers, booleans, null and structural syntax are not detector input. Do not recursively parse a JSON-looking string inside a decoded leaf. Separate leaves, calls and choices never form one synthetic detector string. A guard selecting both scopes visits both messages and these leaves, and produces one configured guard outcome.

The [Chat streaming reference](https://developers.openai.com/api/reference/resources/chat/subresources/completions/streaming-events) describes argument fragments and optional call metadata; the [function-calling guide](https://developers.openai.com/api/docs/guides/function-calling) demonstrates accumulating arguments by tool index. Native or converted client Chat streams use this same inspection contract; other client formats remain outside T1.

## YAML configuration

Set the YAML `llm.policies.guardrails.streaming` field to `Buffered`, with an explicit absolute request timeout in `llm.policies.timeout.requestTimeout`. Each local response guard opts into decoded arguments through its YAML `scope` field:

```yaml
llm:
  policies:
    timeout:
      requestTimeout: 30s
    guardrails:
      streaming: Buffered
      response:
      - scope: [messages, toolInput]
        regex:
          action: mask
          rules:
          - builtin: email
```

This fragment requires the installation's usual model/provider configuration. YAML `scope: [toolInput]` excludes message text; omitting `scope` keeps the existing messages default. YAML `action` accepts the existing `mask`, `reject` and `audit` values. The dashboard's **LLM Guardrails → Edit streaming inspection → Buffered** selector changes the mode and preserves existing scopes; this stage does not add a separate scope editor. Effective model attachments still undergo server-side capability validation. Other client streaming formats with a selected ToolInput guard reject before provider work; ordinary nonstreaming and Disabled controls retain their previous behavior.

## Identity, lifecycle and protected metadata

Use `(choice.index, tool_calls.index)` as stable call identity. Keep concrete event/choice-array/tool-array positions separately for replay. Never infer identity from array position across events. Require unsigned indices compatible with the typed client schema, bounded lifetime call counts, and no duplicate key within one event. Noncontiguous indices and interleaved calls are valid.

Arguments concatenate exactly in received order, including empty fragments. ID, function name and type are metadata: absent/null continuation does not erase them; empty placeholders do not establish identity; repeated nonempty values must agree. At completion require a nonempty ID/name and function type. Reject conflicting supplied identity rather than guessing whether it is a fragment or a replacement. This agrees with the repository Chat stream reader's `set(id/name)` and `append(arguments)` behavior and its writer's optional complete ID/name emission. Fragmented identity dialects are not claimed supported by this initial cell.

Seal arguments at the enclosing choice's explicit finish, or at valid stream termination under the admitted Chat lifecycle. Parsing a prefix successfully does not seal it. Later argument bytes after a choice finishes fail. `[DONE]` cannot make malformed/truncated JSON valid. Preserve the provider finish reason; a length/content-filter ending with a complete object can be inspected, while one with incomplete arguments fails safely. The raw body must still reach genuine EOF, including trailer/error checks.

A supported function call has one known function payload. Custom calls, deprecated `function_call`, unexpected tool families and conflicting content unions under ToolInput fail explicitly. Messages-only policies retain their existing opaque-tool handling. ToolOutput is a different scope (tool results), not an alias for assistant arguments.

Recognized signature metadata makes the whole call immutable. Check source-supported signature aliases at the call/function locations and nested `extra_content.google.thought_signature`. Also recognize the repository's existing converted Gemini signature encoding in call IDs through a narrow shared predicate using its existing separator definition; do not duplicate or decode signature contents. `conversion/ir/completions/write_stream.rs` carries the Gemini signature in the ID via `conversion/generate_content.rs::join_tool_call_id`, so checking only `extra_content` is insufficient.

Preserve signature values and IDs byte-for-byte. Inspect immutable argument values for Reject/Audit. An actual local Mask match becomes that guard's configured Reject; a nonmatching immutable call can coexist with a mutable call that changes. Do not strip signatures or rewrite signed payloads. Known signature aliases inside otherwise unhandled tool metadata branches are rejected, including nested objects/arrays. Supported direct and Google metadata locations retain their existing classification. This metadata-only walk excludes `function.arguments` before traversal: argument object keys named `signature` and JSON-looking string values remain ordinary argument data, not cryptographic metadata. Known signature aliases at unsupported placements are not treated as mutable; this is not discovery of arbitrary vendor signature formats.

## Concrete shared seam

Extend the strict Chat classification with a small explicit tool observer/ledger, used immediately by Buffered assembly. Keep messages-only acceptance unchanged by enabling strict tool assembly only for the admitted ToolInput capability. The ledger owns call metadata, assembled argument strings, concrete replay positions and bounded decoded trees. It is not a new transport parser or generic JSON path registry.

The bounded response adapter presents existing message fields and decoded argument leaves to the existing complete evaluator. Traversal is deterministic by canonical choice/call identity and tree order, independent of chunk arrival. Each mutation slot maps back to the same decoded value. Keep decoded trees synchronized between ordered guards: later guards observe previous mutations. A bounded serializer/validator reconstructs canonical argument strings before another guard logs success. No competing guard loop or unrestricted call to the ordinary raw argument visitor is permitted.

Messages-only webhook choices do not contain tools. Their setter may alter representable message content but must preserve the complete tool manifest. Scoped remote text transports are not allowed to acquire tool coverage accidentally. The infallible `to_llm_response` delegates to the already validated typed assembled response: current runtime requests original complete metadata before guards, so this must not deserialize a sidecar clone or fabricate a default on failure. Fallible serialization remains responsible for sidecar projection and mutation validation. The shared response hook validates canonical size and allowed mutations before the outcome is recorded; a bad intermediate mutation cannot be rescued by a later shrinking guard.

Replay compares decoded before/after values. If no semantic value changes, return original wire exactly, including argument whitespace and escaping. For a changed call, reconstruct the argument string by replacing only changed JSON string-value tokens in its original bytes, put that string into the first existing arguments destination, and set subsequent fragments to empty strings. Preserve numeric lexemes exactly: the existing strict `Value` parser can round large numbers through `f64`, so reserializing the entire tree would silently change untouched executable parameters. Keep its duplicate/depth validation and semantic string traversal; derive concrete value-token ranges with the serde parser and borrowed `RawValue`, without a hand-written tokenizer or global JSON feature change. Bounds include these descriptors and escaped replacement strings. Checked source-span subtraction and end bounds tie each token to the original argument allocation. A serde counting writer measures the exact escaped replacement-string lengths; checked original-minus-replaced-plus-inserted length is proved before allocating the output, then original gaps and encoded changed strings are copied in order. Preserve call metadata, array positions, event metadata, control records and trailers. Validate the complete replacement set and escaped output budget before modifying/releasing it. Empty argument fragments do not delete members of the decoded object.

The shared evaluator already requests client-visible tool logging when ToolInput is selected. Verify the bounded adapter forwards that callback and what owner actually records; a sidecar mutation is not proof the upstream content logger contains sanitized arguments. Tests must inspect actual logged client arguments or document that telemetry limitation explicitly. Do not log a masked verdict before mutation validation, invent remote tool coverage, or fabricate a completed response after provider/inspection failure.

## Resource and failure contract

Use existing Buffered limits and absolute request deadline. Bound aggregate wire, assembled argument bytes, decoded string bytes, JSON depth/node count, call/fragment metadata, canonical response size, all intermediate mutations, escaped argument serialization and final SSE output. The tool-enabled adapter may use checked `2B` temporary canonical staging before replacing stale original arguments: an earlier tool mask can shrink arguments before a later message mask grows text, so checking that stale representation against final `B` would reject a valid final result. The original argument contribution and final non-tool contribution are each bounded by `B`; the substituted canonical still must fit `B` before outcome logging. Messages-only staging is unchanged. Enforce checked reservation before copies; a serialized-size check after unbounded allocation is insufficient. Logical component bounds do not claim a hard allocator/RSS ceiling.

Strict JSON parsing rejects duplicate decoded keys, malformed escapes, trailing values and incomplete values. The existing strict `Value` parser retains its numeric-range and recursion rejection behavior; RawValue provenance does not broaden acceptance to out-of-range numbers or deeper JSON. Accepted numbers may be approximate in the inspection-only tree, but their original tokens are never reconstructed from that approximation. Decode only the known function arguments location. Keys and nonstring values survive semantically unchanged. JSON parsing/shape/identity/size/mapping failures are local inspection errors and cannot become Allow through FailOpen. Preserve existing classified service-failure behavior for independent messages-only remote guards.

Buffered collects and validates before sending headers. Rejection returns the configured rejection; inspection failure is sanitized. Keep the source owner/logger alive through complete guard evaluation and replay validation. Cancellation and failures cannot publish unknown Allows or an unvalidated Mask.

## Acceptance gates

- An authored decoded-value adapter through the existing complete ordered evaluator is the semantic oracle. Explicitly test the difference from ordinary opaque Chat: escaped `alice\u0040example.com` is detected after decoding, a sensitive object key is not inspected, numeric values are not stringified. Preserve ordinary complete/request regression controls.
- All five built-ins and local regex, Mask/Reject/Audit, mixed messages/ToolInput scopes, ordered masks and multiple configured guards. Earlier unresolved tool rejection must retain precedence over a later message guard. Messages-only remote guards must see prior message mutations and preserve tools; nondefault remote ToolInput is rejected before upstream work.
- Nested objects/arrays, sibling strings that must not combine, empty object/leaf, split escapes/surrogate pairs and UTF-8, every representative semantic cut and HTTP partition. Exact no-op wire and parseable changed arguments with preserved nonstring values and original numeric lexemes, including integers beyond u64, long decimals, exponents and signed zero. Compare their raw tokens, not two independently rounded `Value` trees.
- Sparse/interleaved tool indices and choices; repeated compatible metadata and conflicting ID/name/type; absent/empty identity placeholders; custom/deprecated/unknown negative controls. Actual converted Anthropic/Responses/Gemini tool streams, including encoded-ID signatures, must be exercised before claiming those provider routes.
- Known immutable match/nonmatch coexistence, all supported signature placements, and no dropped signature fields. Two-call atomic mutation failure must leave both original values unchanged and skip later guards.
- Parseable prefix followed by extra bytes, duplicate keys, all root types, malformed/truncated/oversized values, finish/DONE/true-EOF mismatches, trailer/read errors, deadline and owner-drop logging. No false Allow or malformed executable call is delivered.
- Exact canonical/intermediate/replay expansion bounds and bounded identity/fragment counts. Local gates, external CI and deployment are separate evidence; none is implied by this contract.

## T2 remains the immediate follow-up

Reuse the same ledger and decoded-value adapter in Enabled mode. Hold each bounded tool value until its semantic boundary, then feed independent leaves through the existing built-in pipeline and cooperative Card/Phone scheduler. Introduce a concrete tool-tree field source and per-scope stage selection retaining original guard ordinals; do not synthesize fake Chat text events or add another body wrapper. Reconstruct a complete argument value only after its leaf projections settle.

The first unresolved argument event can block later ordered wire, including unrelated messages/calls. Account that global retained queue; do not promise arbitrary concurrent message progress or silently switch to Buffered. Prepared leaf changes are not delivered tool mutations until the reconstructed argument replacement enters validated release. Cancellation/late immutability and configured rejection precedence must use the existing shared ledger.

T1 does not finish custom/deprecated calls, other native client tool protocols, scoped cloud ToolInput, ToolOutput/request paths, Realtime, reversible token-restoration integration or detector accuracy. These remain tracked parts of the original goal.

# Statically compiled recognizers

> [!IMPORTANT]
> **Implemented and locally validated; see the [validation record](recognizer-validation.md).** This design produces one gateway executable from this repository. Recognizers are ordinary Rust modules selected by Cargo features. There is no dynamic loader, C ABI, recognizer `.so` package or WASM runtime. The earlier standalone `recognizer-api-v1/NATIVE-LIBRARIES.md`, WIT and ABI proposals are superseded for this goal and are not deployment instructions.

## Ownership and layout

The [recognizer registry](../crates/agentgateway/src/llm/policy/recognizers/mod.rs) is the common inventory used by complete recognition, availability validation, tokenization and the UI catalogue. Algorithms and descriptors live under `crates/agentgateway/src/llm/policy/recognizers/`:

| Configuration ID | Folder | Cargo feature | Incremental profile | Tokenization |
| --- | --- | --- | --- | --- |
| `email` | `email/` | `recognizer-email` | `monotone-open-spans` | Tag `EMAIL` |
| `phoneNumber` | `phone/` | `recognizer-phone` | `closed-spans` | Unsupported |
| `creditCard` | `credit_card/` | `recognizer-credit-card` | `monotone-open-spans` | Unsupported |
| `ssn` | `us_ssn/` | `recognizer-ssn` | `closed-spans` | Unsupported |
| `caSin` | `ca_sin/` | `recognizer-ca-sin` | `closed-spans` | Unsupported |

`common/` contains shared pattern/result interfaces and the finite scanner scheduler. An existing unregistered URL implementation also resides under this tree; it is not a sixth advertised recognizer. Private `pii` and streaming module names use `#[path]` aliases to preserve existing imports and test hierarchy. There is one physical implementation, not a copied fallback.

The recognizer owns findings and detector-specific incremental state. The gateway owns framing, channel identity, ordered guard execution, release, budgets, token storage, restoration and telemetry. Existing finite commitment, open-component, Card drain and Phone row APIs remain intact. This extraction does not replace them with an unproven generic streaming interface or change recognition accuracy.

## Registry and metadata

Each registered folder has a `metadata.rs` descriptor. The registry exports metadata containing `id`, `name`, `description`, `entityType`, `settingsSchema`, `streaming.profile` and optional `tokenization.tag`. `/api/runtime` returns the executing binary's compiled inventory; the UI derives options and descriptions from it. Missing saved IDs remain visible with diagnostics instead of being silently removed.

The registry checks duplicate IDs, duplicate token tags and invalid tag syntax. Tags are one to 32 ASCII characters, begin with an uppercase letter, and otherwise contain uppercase letters, digits or underscores. The tag is independent of a recognizer's entity/mask name: email's entity is `EMAIL_ADDRESS`, while its token tag is `EMAIL`.

Settings v1 accepts only an empty object schema: `type: object`, empty `properties`, `additionalProperties: false`. There is no implemented configurable recognizer-settings execution API. Do not advertise arbitrary JSON Schema controls whose values the backend ignores.

Metadata describes available recognition behavior; it does not grant protocol, scope or signed-content admission. The existing server planner remains authoritative. Adding a complete recognizer does not automatically establish a safe streaming frontier.

## Compile-time availability

Both library and executable crates default to `recognizers-all`, containing the five features above. `recognizer-phone` alone enables the optional `phonenumber` dependency. Customized builds must select their recognizers explicitly when disabling default features; they still need a crypto backend. Release recipes that disable defaults preserve `recognizers-all` unless intentionally building a reduced inventory.

Existing `regex.rules[].builtin` IDs remain compatible. A referenced compiled-out recognizer fails validation and checked runtime lookup; it does not become Allow or fall back to another detector. Defensive unavailable scanner states return inspection errors if a caller bypasses admission. Reduced-build tests must cover ordinary request/response rules as well as verified streaming capability construction.

## Shared request token storage

[TokenStore](../crates/agentgateway/src/llm/policy/tokenization.rs) owns one request nonce, issued values, per-tag prefixes and deduplication by `(tag, exact original)`. Recognizers return source ranges; they do not construct tokens or receive the original-value map. The provider sees issued tokens, including their nonce, but never the restoration map.

Email issues:

```text
<AGW_TOKEN_EMAIL_<request-nonce>_<index>>
```

The nonce is a fresh UUID rendered as 32 hexadecimal characters. The index is canonical decimal. Restoring a token requires its exact issued tag, request nonce and matching index/tag association. A token from another request, an unknown tag, a noncanonical index or the old `AGW_EMAIL` format remains literal. No previous-process token state is imported.

All enabled recognizers inspect the same original field before rewriting. Valid nonempty UTF-8 byte ranges are ordered by start, configured recognizer ID in lexicographic order, then end. Identical ranges use the first configured ID. Non-identical overlapping ranges reject the request before dispatch, preventing an overlapping finding from exposing an uncovered suffix. Generated markers are not scanned again during that tokenization pass. This conflict rule is distinct from ordered response guards, which intentionally inspect preceding transformed output.

The inherited cap is 4,096 distinct tagged values per request. Reusing an existing tagged value does not consume another entry. Invalid spans, unavailable capabilities or exhausted mappings terminate request processing before provider dispatch; this is not a promise to roll back an internally mutated request object. Restoration retains only a suffix compatible with an issued prefix and at most 20 pending index digits, per existing channel rules. These are logical bounds, not an allocator/RSS ceiling.

## Configuration and integration

One flat boolean map is used at global, provider and model levels:

```yaml
tokenization:
  email: true
  phoneNumber: false
```

Each key is the same registry ID used by built-in guard configuration. `true` requires that recognizer's tokenization capability. `false` is valid for any compiled registered recognizer, including one without tokenization support. Unknown or compiled-out keys are errors even when false. Null, strings and nested option objects are invalid. Omitted keys inherit independently; model keys override provider keys, which override global keys. Explicit false does not erase unrelated inherited keys.

The existing supported tokenization surface remains incoming Chat Completions and its text/tool restoration channels. Preserve:

```text
request guards → tokenization → provider → response guards → restoration → client
```

Response guards do not recheck deliberately restored originals. Enabled uses the existing restorer after the guard wrapper. Explicit Buffered restores guarded replay bytes inside the existing deadline and accepted-output bound, with collector trailers retained separately. Do not restore only the message guard's canonical view: it can omit opaque/custom/legacy tool fields that restoration already supports. See the [integration contract](streaming-safeguards-token-integration.md).

> [!WARNING]
> This extraction does not add protocol/signed-field restoration coverage. The inherited streaming restorer is data-only and lacks the complete-response restorer's signed-field skip; it does not establish signed-stream safety or incremental trailer preservation. Marker completion alone is not full protocol completion. Restored strings can allocate before the accepted-output check. These limitations remain explicit, and Buffered is never an automatic fallback.

## Acceptance and remaining work

Default and reduced-feature compilation, absent-feature configuration rejection, descriptor collisions, metadata-driven UI, per-key inheritance, generic store tampering/splits/overlaps, existing recognizer parity and combined guard/restoration suites are required gates. Synthetic multi-tag store tests validate reuse without advertising another production tokenizing recognizer. The [validation record](recognizer-validation.md) distinguishes the executed gates from source review and environment limitations.

The wider safeguards capability and review maps remain separate. Other protocols/tools, restoration lifecycle improvements and recognition accuracy work are not completed by reorganizing the registry. Developer instructions are in [Recognizer development](../docs/recognizer-development.md).

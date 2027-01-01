# Developing a compiled recognizer

> [!IMPORTANT]
> Recognizers compile into the normal `agentgateway` executable. This guide supersedes earlier `.so`, C ABI and WIT proposals for this goal. No plugin installation or runtime code loading is required. The [validation record](../architecture/recognizer-validation.md) documents executed checks and their limits; the commands below are developer instructions.

## Build the intended inventory

The default executable includes all five registered recognizers:

```sh
cargo build --release -p agentgateway-app
```

For an email-only executable, disable defaults and select a crypto backend:

```sh
cargo build --release -p agentgateway-app --no-default-features --features crypto-aws-lc,recognizer-email
```

The output is the usual `target/release/agentgateway` executable. `--features recognizer-email` without `--no-default-features` does not remove other default recognizers: Cargo features are additive. Select allocator/UI features separately using the existing build workflow. `recognizers-all` restores the default detector set. A no-recognizer build is useful for unavailable-configuration tests, not a hidden fallback inventory.

## Source contract

Start in [policy/recognizers](../crates/agentgateway/src/llm/policy/recognizers/mod.rs). The complete-text interface remains the Rust trait in `common/recognizer.rs`:

```rust
pub trait Recognizer {
    fn recognize(&self, text: &str) -> Vec<RecognizerResult>;
    fn name(&self) -> &str;
}
```

`RecognizerResult` retains `entity_type`, `matched`, `start`, `end` and `score`. Coordinates are nonempty half-open UTF-8 byte ranges into the supplied string, not character offsets. Preserve match ordering, validation and score semantics. Do not change accuracy silently during extraction. Metadata registration is separate from this trait; there is no foreign ABI or arbitrary settings constructor.

For incremental support, study the existing finite, email and Phone implementations and tests. They include raw-selection cursors, immutable accepted ranges, open components, finite temporary-copy reservations and resumable work. A `supportsStreaming` boolean or regex width estimate cannot replace these contracts. Reuse the existing channel/pipeline interfaces and prove complete-versus-streamed parity, source partitions, true logical EOF, quotas, open-span extension and cancellation before adding an admitted streaming mapping.

## Add a recognizer

1. Create `crates/agentgateway/src/llm/policy/recognizers/<name>/` with the implementation, tests and `metadata.rs`. Keep one physical source. Existing private `#[path]` aliases may remain to preserve reviewed imports; do not copy algorithms into another runtime.
2. Add a stable configuration variant/ID to `Builtin` and its `id()` mapping in `policy/mod.rs`. Register the descriptor and factory in `recognizers/mod.rs`. The closed configuration enum is intentional: a folder or descriptor alone is not registration.
3. Add `recognizer-<name>` features to both `crates/agentgateway/Cargo.toml` and `crates/agentgateway-app/Cargo.toml`, forwarding from executable to library. Gate implementation and incremental state as well as inventory. Make dedicated dependencies optional. Decide explicitly whether the detector belongs in `recognizers-all`; that group currently contains the existing five. The crate build script derives `agw_all_builtin_recognizers` from individual feature flags for shared test fixtures; update that predicate if their required detector set changes.
4. Supply plain-text ID/name/description, entity type, reviewed streaming profile and optional tokenization tag. Current settings metadata must remain the empty-only schema. Ensure the complete recognizer's entity/name and streaming fixed marker remain consistent. Metadata does not grant protocol support.
5. Add checked availability and, only when proven, the existing streaming factory/planner mapping. Missing compiled features must produce an error before provider dispatch. Do not use inactive/no-op state as an unavailable detector fallback.
6. Regenerate the normal configuration schema/types and exercise the runtime catalogue and UI. Options and descriptions come from `/api/runtime`; do not add detector-specific frontend lists. Preserve saved unavailable IDs with diagnostics and explicit removal.

The runtime catalogue is not a remote executable manifest. Names/descriptions are data; the application loads no recognizer HTML or JavaScript. The existing URL implementation is unregistered and is not part of the five-recognizer inventory.

## Optional pseudonymization

Declare `tokenization: Some(TokenizationMetadata { tag: "YOUR_TAG" })` only when the recognizer should support request tokenization. Tags must be unique across the compiled registry, one to 32 ASCII characters, begin with an uppercase letter and otherwise use uppercase letters, digits or underscores. Registry validation rejects collisions and malformed tags. An entity name such as `EMAIL_ADDRESS` need not equal the token tag `EMAIL`.

The gateway's shared `TokenStore` creates the nonce and issues `<AGW_TOKEN_<TAG>_<nonce>_<index>>`. Supply valid findings; never embed a marker formatter, restoration map or nonce in the recognizer. Deduplication is per `(tag, original)`. An original value must be complete before issuance; an open streaming match is not yet a complete recoverable value.

Configuration is identical for all IDs:

```yaml
tokenization:
  email: true
  phoneNumber: false
```

A compiled descriptor without tokenization support permits false but rejects true. Unknown/uncompiled keys reject either value. Empty maps inherit; explicit per-key values override broader scopes without clearing other keys. v1 has no nested `{enabled: ...}` object or ignored recognizer options. The empty metadata settings schema describes the absence of configurable options; do not add a `settings` key to YAML.

Tokenization scans original input for all active recognizers, then deduplicates identical ranges by lexicographic configured ID priority. Non-identical overlapping ranges reject the request before dispatch; no part of a conflicting sensitive range is silently released. It never rescans generated tokens. Response guard ordering is different and remains unchanged. Current restoration scope stays Chat Completions; a new tag does not grant restoration support to another protocol or signed field.

## Required tests

Use existing module filters and verify each selects nonzero tests. Cover:

- Default-all, email-only and no-recognizer builds; absent-feature request/response, Enabled and Buffered configurations fail explicitly. Test executable feature forwarding and optional dependencies, not only library compilation.
- Descriptor ID/tag collisions, malformed tags, entity consistency, actual runtime inventory, empty-only settings and preservation of unavailable UI selections.
- Existing complete results and streaming partition/EOF/resource/cancellation tests. Retain fixed-marker and ordered-stage behavior.
- Generic store same-tag reuse, cross-tag separation, request isolation, tag/nonce/index tampering, canonical indices, every UTF-8/token split, adjacent heterogeneous markers, overlap ordering and invalid range/mapping exhaustion.
- Per-key global/provider/model precedence with explicit false, unknown/uncompiled IDs and unsupported true values; preserve unrelated guard and streaming settings.
- Actual combined HTTP ordering, progressive Enabled behavior, Buffered header withholding, opaque/custom/legacy tool restoration, restored-output limits and source cancellation. Run restoration byte-boundary suites after shared transport-helper changes.

Example reduced-library checks (use the project's selected toolchain and crypto backend):

```sh
cargo check -p agentgateway --lib --no-default-features --features crypto-aws-lc
cargo check -p agentgateway --lib --no-default-features --features crypto-aws-lc,recognizer-email
cargo test -p agentgateway --lib registry_inventory_matches_compiled_features
```

These checks alone do not certify every protocol or process RSS. Distinguish source review, executed local tests, CI, publication and deployment. See the [architecture and limitations](../architecture/recognizers.md) and the safeguards review map for remaining work.

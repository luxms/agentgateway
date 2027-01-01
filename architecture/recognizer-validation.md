# Recognizer implementation validation

This record covers the static recognizer registry, uniform configuration and shared token store on top of combined baseline `4114d196`. See the [review map](recognizer-review-map.md) for RG-01–06 and the separate SG/INT history. Final local validation passed on 2027-01-01 for backend commit `1d301aad` and UI commit `ee495db9`. The following documentation-only commit records the evidence. Remote CI and deployment are separate.

## Environment and commands

Local macOS, Rust 1.100.0, CI profile. UI uses Node 26.13.0 and pnpm 12.18.0 rather than the repository pins 26.15.0/12.29.0. Dependencies and lockfiles were not upgraded. Rust jobs run serially against the existing shared target directory.

| Gate | Evidence |
| --- | --- |
| Initial default library check | Passed; later test-path and provider-validation edits require the final gates below. |
| Configuration schema generation | `cargo run --locked --profile ci -p xtask -- schema` passed. Tokenization is an object with boolean additional properties. |
| Rust formatting | `cargo fmt --all --check` passed after relocating all phone tests and declaring stream test child paths explicitly. |
| UI typecheck | Passed using the regenerated Rust schema. |
| UI lint | Biome passed, 232 files. |
| UI unit tests | 58 passed, no failures. |
| UI browser tests | Full run: 150/152 passed. An outdated wording assertion was corrected and its targeted rerun passed; the existing lazy Monaco editor case passed unchanged on targeted retry. All six new recognizer scenarios passed in the full run. This was not a single clean 152-case run. |
| Production UI build | Passed after schema/type validation and browser tests. |
| Default Rust regressions | `cargo test --locked --profile ci --tests --benches --examples --no-fail-fast`: **5,847 passed, zero failed, seven ignored**, across 19 harnesses, after the final test-gate simplification. |
| Reduced-feature tests and executable checks | **15 passed** with no recognizers; **43 passed** with email only, including real SSE Mask/Reject and restoration tests. Final runs had no compiler warnings. Library and executable checks passed for both selections and for all five individually selected features. The email-only application dependency graph excludes `phonenumber`. |
| Clippy with warnings denied | Passed across all targets for the default workspace, and for both library/executable with no recognizers, email only, and all five selected individually without `recognizers-all`. |
| Final executable with UI | `cargo build --locked --profile ci -p agentgateway-app --features ui` passed; the resulting development executable successfully ran `--version` (CI profile, x86_64 macOS). |

## Reproducing the Rust gates

```sh
cargo test --locked --profile ci --tests --benches --examples --no-fail-fast
cargo clippy --locked --profile ci --all-targets -- -D warnings -D clippy::disallowed_methods -D clippy::disallowed_fields
cargo test --locked --profile ci -p agentgateway --lib --no-default-features --features crypto-aws-lc -- recognizers::registry_tests tokenization::store_tests provider_tokenization_
cargo test --locked --profile ci -p agentgateway --lib --no-default-features --features crypto-aws-lc,recognizer-email -- recognizers::registry_tests tokenization:: email_feature_ provider_tokenization_ email_tokenization_uses
cargo fmt --all --check
```

Reduced lint cells select both `-p agentgateway -p agentgateway-app`, use `--all-targets --no-default-features`, and forward `agentgateway-app/crypto-aws-lc` plus either no recognizers, `agentgateway-app/recognizer-email`, or all five individual application recognizer features. They use the same warnings-denied flags above. The last cell deliberately omits the `recognizers-all` shortcut.

## Review-driven corrections

- The first full Rust run passed 5,846 cases and failed one new fixture because it used lowercase streaming mode names. Correcting the fixture to `Disabled`/`Enabled`/`Buffered` produced the clean final run. Clippy corrections were a factory type alias and two collapsed conditions; reduced-build test-only observation gates were tightened and centralized.
- Provider tokenization fragments now validate before overrides, including unused providers. Tests cover an unsupported true hidden by a model false and unknown unused-provider IDs.
- Generic tokenization rejects non-identical overlapping findings before issuing tokens for that field. Exact duplicate ranges deduplicate deterministically; a partially covered sensitive suffix cannot be released by skipping the later finding.
- Duplicate YAML/JSON keys, wrong value types, invalid UTF-8 ranges, tag/nonce/index tampering and mapping exhaustion have direct tests.
- Email-only SSE smoke tests remain enabled independently of the all-detector test groups. They exercise Mask and Reject at every UTF-8 content boundary with whole-body and byte-at-a-time transport.
- Three existing Phone test modules moved with the implementation. Explicit child paths preserve the original stream test hierarchy after module relocation.
- A dependency-free build-script predicate replaces repeated test-only five-feature gates. Direct checks covered no features, email only, all five, and each single missing feature; only the complete set enables the shared observer suites.
- Direct byte comparison confirmed all five complete recognizer implementations are unchanged from baseline `4114d196`.

## Limits of this evidence

Browser tests mock the configuration APIs. Optional PostgreSQL/Keycloak/live-provider prerequisites are not enabled; those cases may return early rather than appear as ignored tests. Local tests do not establish remote CI or deployed behavior. No upstream publication, main/dranik merge or production configuration change is part of this increment. Existing protocol, signed-stream, incremental trailer and restored-allocation limitations remain documented in [the architecture](recognizers.md); extracting the shared store does not remove them.

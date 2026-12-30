# Streaming safeguards: maintainer review map

Tracking: [Luxms issue #4](https://github.com/luxms/agentgateway/issues/4) · [draft PR #5](https://github.com/luxms/agentgateway/pull/5).

> [!IMPORTANT]
> `SG-*` are local review IDs, not upstream issue numbers. The first table lists fixes to existing paths. The second lists protections in the new optional Buffered path. Neither table certifies the existing Enabled window implementation against sensitive-prefix disclosure.

Keep these IDs stable. Update each row with its published fix commit and regression evidence; add distinct findings without renumbering earlier ones. Keep unimplemented guarantees in the open-work list.

## Short list of existing-path fixes

| ID | Problem → change | Fix commit | Representative regression |
| --- | --- | --- | --- |
| SG-01 | Streaming mask verdict discarded → reject unsupported masks, including remote masks under FailOpen. | [c88d3174](https://github.com/luxms/agentgateway/commit/c88d3174) | `streaming_mask_verdict_rejects_and_records_rejection`, `streaming_webhook_mask_does_not_fail_open` in [policy tests](../crates/agentgateway/src/llm/policy/tests.rs). |
| SG-02 | Malformed/oversized SSE forwarded unchecked → terminate inspection without releasing held content. | [2933dd68](https://github.com/luxms/agentgateway/commit/2933dd68) | `malformed_and_truncated_events_do_not_release_held_content` and exact-limit cases in [stream tests](../crates/agentgateway/src/llm/policy/streaming_guardrails.rs). |
| SG-03 | Error cleanup/trailer ordering can expose retained data → terminal failure state, immediate cleanup and data-before-trailers ordering. | [2933dd68](https://github.com/luxms/agentgateway/commit/2933dd68) | `upstream_error_discards_pending_data_and_stops_polling`, `trailers_wait_for_held_data_and_are_discarded_on_rejection` in [stream tests](../crates/agentgateway/src/llm/policy/streaming_guardrails.rs). |
| SG-04 | A guard that never evaluated content can record Allow → only record an actual evaluation outcome. | [2933dd68](https://github.com/luxms/agentgateway/commit/2933dd68) | `uninspected_stream_errors_do_not_record_allow` in [stream tests](../crates/agentgateway/src/llm/policy/streaming_guardrails.rs). |
| SG-05 | Independent Chat choices/simple text fields mixed into one window → explicit choice/field identities and bounded retained channels. | [0ed49e10](https://github.com/luxms/agentgateway/commit/0ed49e10) | `chat_email_detection_is_independent_of_other_choices_and_fields`; HTTP `llm_streaming_guard_preserves_choice_identity` in [HTTP tests](../crates/agentgateway/tests/tests/llm.rs). |
| SG-06 | HTTP frame grouping changes scheduling; working copies/poll work grow poorly → bounded decoder feeds, consumed-event scheduling and cooperative polling. | [3107c9dc](https://github.com/luxms/agentgateway/commit/3107c9dc) | `event_thresholds_are_independent_of_transport_partitions` in [retention tests](../crates/agentgateway/src/llm/policy/streaming_guardrails/retention_tests.rs); HTTP `llm_streaming_guard_release_is_independent_of_provider_body_grouping`. |
| SG-11 | Duplicate JSON keys hide earlier values from inspection while original bytes remain forwardable → both existing SSE inspectors use the same strict parser as Buffered; parser failures terminate even under FailOpen. | [dd76a5d7](https://github.com/luxms/agentgateway/commit/dd76a5d7) | Every byte split/escaped/nested-key cases in [duplicate tests](../crates/agentgateway/src/llm/policy/streaming_guardrails/duplicate_tests.rs); four [HTTP cases](../crates/agentgateway/tests/tests/llm_streaming_json.rs), including valid Enabled and unchanged Disabled controls. |
| SG-12 | Released SSN prefixes and artificial window boundaries → a single SSN Reject rule on Chat message fields uses real per-channel commitment, with ordered/bounded event retention and no window fallback. Other Enabled policies remain outside this guarantee. | [424e7b73](https://github.com/luxms/agentgateway/commit/424e7b73) | Complete-recognizer [frontier matrix](../crates/agentgateway/src/llm/policy/streaming_ssn/tests.rs); Buffered-oracle splits, limits, termination, fairness and queue recovery in [body tests](../crates/agentgateway/src/llm/policy/streaming_guardrails/committed_tests.rs); gated progress and CEL rejection in [HTTP tests](../crates/agentgateway/tests/tests/llm_streaming_ssn.rs). |

## New optional Buffered path — separate review scope

These are new-path guarantees, not fixes applied to every existing protocol or to Enabled.

| ID | Implemented protection | Fix location | Representative regression |
| --- | --- | --- | --- |
| SG-07 | Collect and inspect complete Chat message fields before headers; ordered masks produce sanitized SSE; reject with the configured HTTP status. | [406e60eb](https://github.com/luxms/agentgateway/commit/406e60eb): [runtime](../crates/agentgateway/src/llm/mod.rs), [collector/replay](../crates/agentgateway/src/llm/policy/buffered_chat.rs). | `buffered_chat_withholds_headers_until_split_email_verdict`, `buffered_ordered_guards_inspect_preceding_mask_output`. |
| SG-08 | Bound intermediate mask expansion, aggregate text and serialized replay before release; retain the managed body through the verdict without duplicating guard outcomes. | [406e60eb](https://github.com/luxms/agentgateway/commit/406e60eb): [shared regex path](../crates/agentgateway/src/llm/policy/mod.rs), [runtime ownership tests](../crates/agentgateway/src/llm/tests/buffered_tests.rs). | Rule/aggregate/Unicode boundary cases in [collector tests](../crates/agentgateway/src/llm/policy/buffered_chat/tests.rs); `buffered_owner_survives_verdict_and_logs_exactly_one_guard_result`. |
| SG-09 | Reject content copies/ambiguity that cannot be safely replayed: duplicate decoded JSON keys, logprob tokens, unsupported snapshots and signatures. | [406e60eb](https://github.com/luxms/agentgateway/commit/406e60eb): [collector/replay](../crates/agentgateway/src/llm/policy/buffered_chat.rs). | `duplicate_json_members_reject_before_any_noop_or_mask_replay`, signed/unrepresentable cases and actual HTTP duplicate-key failures. |
| SG-10 | Validate effective inherited modes; reject unsupported selected operations before provider dispatch; enforce one absolute deadline with consistent 504 classification. | [406e60eb](https://github.com/luxms/agentgateway/commit/406e60eb), UI [9470d14b](https://github.com/luxms/agentgateway/commit/9470d14b): [admission](../crates/agentgateway/src/proxy/httpproxy.rs), [configuration](../crates/agentgateway/src/types/local.rs), [UI](../ui/src/pages/Guardrails.tsx). | `buffered_model_promotion_validates_all_effective_attachments`, request-only Realtime admission, active-trickle deadline and UI promotion regressions. |

## Still open — do not describe as fixed

- Incremental safe-release frontiers and true lexical boundaries beyond the exact single-rule SSN Reject Chat cell. Legacy windows still cannot repair a previously released sensitive prefix.
- Verified incremental masking/detection for each built-in, arbitrary-rule eligibility and latency/retention limits.
- Additional protocols, reasoning-detail item identities, tools, final snapshots, remote mutation guards and Realtime lifecycle/mutation behavior.
- Shared-helper integration with the separate email-token restoration feature and recognizer accuracy changes.

Review existing-path fixes first, then the optional Buffered slice. The [implementation plan](streaming-safeguards-implementation.md) records stage evidence; the [test plan](streaming-safeguards-tests.md) distinguishes unit, wire, HTTP and environment-dependent coverage. This map is maintained in the Luxms fork; no upstream issue, comment or PR has been published by this task.

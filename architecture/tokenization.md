# Data tokenization (Beta)

This is an early feature available for testing and feedback

Choose a compiled recognizer under **LLM Guardrails > Data tokenization**, or configure it in YAML. Email is currently the only shipped recognizer that advertises pseudonymization support

The YAML setting `llm.policies.guardrails.tokenization` is a map of recognizer IDs to booleans. Every recognizer uses the same shape: `true` enables pseudonymization, `false` disables it, and an omitted key inherits from the broader scope. There is no email-specific configuration type. Enabling a recognizer without tokenization capability, or configuring an ID not compiled into this gateway, is an explicit validation error

```yaml
llm:
  policies:
    guardrails:
      tokenization:
        email: true
```

The selected concrete model's `guardrails.tokenization.email` takes precedence over its referenced named provider's `defaults.guardrails.tokenization.email`, then the global value. The default is disabled. `false` explicitly disables tokenization. Removing `email` restores inheritance, including when `tokenization: {}` is present. Virtual models use the value of the concrete target selected for each attempt.

The named-provider and concrete-model editors expose one metadata-driven tokenization selector per capable recognizer (currently **Email tokenization**). In the model editor, open **Advanced** to find it:

- **Inherit** removes the local `email` override and uses the provider/global setting.
- **Enabled** writes `email: true` at that scope.
- **Disabled** writes `email: false` at that scope.

The selector shows the effective value and its source. If an inherited setting cannot be read, the UI reports it as unavailable. Saving a tokenization change preserves unrelated guardrails and provider defaults.

```yaml
llm:
  policies:
    guardrails:
      tokenization:
        email: true
  providers:
  - name: example-provider
    provider: openAI
    defaults:
      guardrails:
        tokenization:
          email: false
  models:
  - name: inherits-provider
    provider:
      reference: example-provider
  - name: enables-tokenization
    provider:
      reference: example-provider
    guardrails:
      tokenization:
        email: true
```

This configuration applies only to incoming Chat Completions requests, normally sent to `POST /v1/chat/completions`, including streaming requests. Clients request streaming with the JSON request body field `"stream": true`; no provider streaming setting is required in YAML. Other APIs, such as `POST /v1/responses`, `POST /v1/messages` and `POST /v1/embeddings`, continue to work normally without email tokenization. Email addresses in those requests can reach the provider unchanged. The provider can use a different wire format internally, provided the gateway translates it to and from Chat Completions

The gateway replaces standard email addresses in system messages, conversation text, tool results and tool arguments. It reuses the built-in ASCII email recognizer. Internationalized email addresses are outside this first version. It does not inspect images, audio, attachments, headers, metadata or tool definitions, and it does not decode obfuscated addresses or JSON escapes inside tool argument strings. This is a scoped text transformation, not a complete data loss prevention system

Each request gets a random token namespace and a shared private in-memory map. Every capable recognizer supplies a registered, unique tag; email supplies `EMAIL`. The gateway issues `<AGW_TOKEN_EMAIL_4f89279340ab4e28a9b9ce0f57aca0b2_0>`. Tags are uppercase ASCII with digits/underscores, begin with a letter and have at most 32 bytes. Duplicate or invalid tags are rejected.

Repeated exact values deduplicate by `(tag, original value)`, not by value alone. Restoration verifies the full request prefix and tag/index association, so one recognizer's marker cannot retrieve another recognizer's value. The request nonce is visible inside the opaque marker; the original-value mapping is not sent to the provider. Mappings are not shared between requests or replicas and are not persistent. The existing 4096-entry quota applies across all tags in a request. Old `<AGW_EMAIL_...>` markers are ordinary literal text, not a compatibility format.

When several capable recognizers are configured, each inspects the original text. Generated markers are never fed into another recognizer. Exact duplicate ranges use lexicographic recognizer-ID priority. Any other overlap rejects the request before dispatch, so a conflicting finding cannot expose an uncovered suffix. Inheritance merges each key independently; changing `email` does not remove unrelated recognizer overrides

Request enrichment runs before replacement, as do request guards configured in YAML under `llm.policies.guardrails.request`. Addresses already masked by a request guard cannot be restored. Response guards configured in YAML under `llm.policies.guardrails.response` inspect the tokenized reply before restoration

Streaming response guard evaluation is controlled by the YAML setting `llm.policies.guardrails.streaming`, which accepts `Enabled`, `Buffered` or `Disabled` and defaults to `Disabled`. The guardrails UI exposes these modes. `Buffered` is explicit complete-response inspection with supported-protocol, deadline and buffer requirements. This YAML setting enables guard evaluation on streamed replies; it does not request streaming from the LLM. Email token restoration works for streamed replies independently of this setting, and enabling data tokenization does not enable or change streaming response guard behavior

Nonstreaming replies restore tokens through the response text visitor. Explicit Buffered streaming restores the guarded SSE replay through the shared streaming restorer, within the original deadline and output bound; collector trailers are retained separately. Enabled streaming restores after provider translation and response guards. Each choice and text or tool argument channel has its own pending prefix. Ordinary text is emitted immediately, while a possible token prefix waits for subsequent deltas. Usage events and finish reasons are retained. Usage and log probabilities still describe the provider text, whose length can differ from the restored text. At a normal choice finish, incomplete tokens are emitted literally. A truncated stream with a pending prefix fails instead of silently losing text

Only exact tokens from the current request are restored. Unknown, altered, wrong-tag, noncanonical-index and previous-request tokens remain unchanged. Addresses newly invented by the model are not tokenized on the response path

For tokenized Chat Completions requests, prompt and completion message logging on the successful LLM path sees the tokenized text. Other APIs retain their existing logging behavior. Request guards, configured request mirrors, diagnostic tracing and other HTTP policies can still see the original request. This feature does not sanitize all logs or protect the mapping against process memory inspection

The local configuration and admin API support this policy. The xDS protocol has not been extended with a data tokenization field

Run the focused behavior tests with

```sh
cargo test --locked --profile ci -p agentgateway --lib tokenization
```

See [the recognizer architecture](recognizers.md) and [developer guide](../docs/recognizer-development.md) for Cargo feature selection, per-recognizer metadata and the shared tokenization contract.

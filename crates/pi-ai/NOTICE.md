# Upstream reference

The canonical message model, streaming event contract, and provider layering in
this crate are a Rust rewrite informed by
[`@earendil-works/pi-ai`](https://www.npmjs.com/package/@earendil-works/pi-ai)
(MIT, author Mario Zechner). This crate is distributed under GPL-3.0-only.

No upstream runtime, Bun, Node.js, or OAuth browser UI is bundled. Provider
catalog data and protocol shapes should be checked against the installed
upstream package; tests must use local fixtures, never real credentials.

## Observed upstream semantics (pi-ai 1.5.0)

The preset limits, context windows, list prices, cache prices, and Gemini 2.5
Pro 200k-token price tier were transcribed from the installed package's
`dist/providers/data/{openai,anthropic,google}.json`. Protocol behavior was
checked against `dist/api/{openai-completions,anthropic-messages,google-generative-ai,google-shared}.js`:

- OpenAI: uncached input is `prompt_tokens - cached_tokens - cache_write_tokens`;
  `completion_tokens` already includes reasoning tokens; `finish_reason`
  `content_filter`, `network_error`, and unknown values are errors, not
  successful stops.
- Anthropic: `end_turn`, `stop_sequence`, and `pause_turn` map to stop;
  `max_tokens` maps to length; `tool_use` maps to tool use; `refusal` and
  `sensitive` are errors. Usage keeps input, cache read, and cache write
  separate while output tokens may be revised by `message_delta`.
- Google: uncached input subtracts cached prompt tokens, output adds candidate
  and thought tokens, thought tokens are reported as reasoning, only `STOP`
  and `MAX_TOKENS` finish reasons are successful (a `STOP` with emitted
  function calls becomes tool use).

## Project-added semantics

The JSON preset/overlay registry, custom OpenAI-/Anthropic-compatible endpoint
registration, typed capability validation, integer micros pricing, environment
credential resolver and secret redaction, cancellation signal, SSE byte decoder,
and partial-message snapshot handle are original to this project. No upstream
TypeScript source was copied; the Rust modules and tests were written for this
repository.


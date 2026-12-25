# Upstream reference

The canonical message model, streaming event contract, and provider layering in
this crate are a Rust rewrite informed by
[`@earendil-works/pi-ai`](https://www.npmjs.com/package/@earendil-works/pi-ai)
(MIT, author Mario Zechner). This crate is distributed under GPL-3.0-only.

No upstream runtime, Bun, Node.js, or OAuth browser UI is bundled. Provider
catalog data and protocol shapes should be checked against the installed
upstream package; tests must use local fixtures, never real credentials.


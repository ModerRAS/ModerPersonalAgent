//! Provider-neutral message types and protocol adapters for the agent runtime.
//!
//! The canonical model follows the concepts of `@earendil-works/pi-ai` (MIT):
//! Data-driven provider presets, a small set of API-family adapters, and
//! credentials resolved separately from model metadata. Provider dispatch never
//! stores secrets in messages or events.

pub mod events;
pub mod types;

pub use events::*;
pub use types::*;


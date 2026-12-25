//! PI-style agent loop kernel. The loop is a plain asynchronous state machine,
//! never an actor or a persistence owner; Thread actors enqueue and persist runs.
//!
//! This crate is implemented by the agent-loop workstream and depends only on
//! injected model/tool/event ports plus the canonical types from
//! `personal-agent-pi-ai`.


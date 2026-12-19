//! Client market node: one process that ingests every exchange, owns market
//! state in memory, and streams conflated updates to its customers over SSE.
//!
//! Data flows one way: `exchange` -> `state` -> `delivery` -> `api`.

pub mod api;
pub mod config;
pub mod delivery;
pub mod exchange;
pub mod market;
pub mod node;
pub mod sim;
pub mod state;

//! PH-DL Rust backend library.

pub mod api;
pub mod auth;
pub mod config;
pub mod db;
pub mod engine;
pub mod error;
pub mod events;
pub mod loop_monitor;
pub mod parsers;
pub mod redaction;
pub mod services;
pub mod state;
mod urlsplit;

pub use api::{build_app, build_router};
pub use config::EnvSettings;
pub use state::AppState;

/// API / application version reported by `/api/health`.
pub const APP_VERSION: &str = env!("CARGO_PKG_VERSION");

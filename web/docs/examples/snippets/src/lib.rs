//! Every guest example the documentation shows, compiled. Each module
//! holds one page's snippets between `ANCHOR` comments; the pages quote
//! them verbatim.

extern crate alloc;

pub mod auth;
pub mod collections;
pub mod crypto;
pub mod derived;
pub mod methods;
pub mod modules;
pub mod queues;
pub mod sql;
pub mod time;

#[cfg(target_arch = "wasm32")]
flower_sdk::export!(collections::APP);

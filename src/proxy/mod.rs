//! Data plane: accept loop, request pipeline, header rewriting, and connection draining.

mod body;
mod handler;
mod headers;
mod server;

pub use server::{DrainReport, Server};

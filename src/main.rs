//! `ballast` binary: a thin shell over the library crate.

use std::process::ExitCode;

fn main() -> ExitCode {
    eprintln!("ballast: Phase 0 scaffold, the proxy arrives in Phase 1");
    ExitCode::FAILURE
}

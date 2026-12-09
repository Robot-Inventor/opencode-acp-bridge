//! opencode-acp-bridge — ACP agent that bridges Zed (and any ACP client) to a
//! shared opencode server over its HTTP API.
//!
//! Binary entry point: parse args → serve the ACP agent on stdio. The
//! connection (resolve → probe → daemon auto-start) is established at
//! `initialize` — the first client-visible moment — so a failed startup
//! reaches the client as a classified error instead of a silent exit.
//! **stdout is the JSON-RPC channel — all logging goes to stderr.**

use std::process::ExitCode;
use std::sync::Arc;

use agent_client_protocol::Stdio;
use opencode_acp_bridge::acp::agent::{AgentService, OpenCodeBackend};
use opencode_acp_bridge::bridge::args::{ParseOutcome, RunOptions, USAGE, parse_args};
use opencode_acp_bridge::bridge::backend::HttpBackend;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    match parse_args(std::env::args()) {
        ParseOutcome::Help => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        ParseOutcome::Version => {
            println!("opencode-acp-bridge {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        ParseOutcome::Error(msg) => {
            eprintln!("error: {msg}");
            ExitCode::from(2)
        }
        ParseOutcome::Run(opts) => run(opts).await,
    }
}

async fn run(opts: RunOptions) -> ExitCode {
    init_tracing();

    // The connection supervisor owns resolve / probe / auto-start; serving
    // starts immediately (millisecond startup) and the first connection
    // attempt runs when the client sends `initialize`.
    let backend: Arc<dyn OpenCodeBackend> = Arc::new(HttpBackend::for_mode(opts.mode));
    let service = Arc::new(
        AgentService::new(backend)
            .with_no_aft(opts.no_aft)
            .with_zed_git_add(opts.zed_git_add)
            .with_show_synthetic(opts.show_synthetic)
            .with_shell_terminal(opts.shell_terminal),
    );

    // Runs until the stdio connection closes (stdin EOF → clean exit).
    match service.serve(Stdio::new()).await {
        Ok(()) => {
            tracing::info!("stdio connection closed, exiting");
            ExitCode::SUCCESS
        }
        Err(e) => {
            tracing::error!(error = %e, "ACP server exited with an error");
            ExitCode::FAILURE
        }
    }
}

/// Logs go to **stderr** only — stdout is the JSON-RPC channel and must stay
/// byte-clean. Level from `RUST_LOG`, default `info`.
fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}

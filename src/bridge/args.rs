pub const USAGE: &str = "\
opencode-acp-bridge — ACP agent bridging Zed (and any ACP client) to a shared
opencode server over its HTTP API.

USAGE:
    opencode-acp-bridge [--attach <url>] [--help] [--version]

OPTIONS:
    --attach <url>   Connect to the opencode server at <url>
                      (e.g. http://127.0.0.1:44041). The password is read from
                      the OPENCODE_PASSWORD or OPENCODE_SERVER_PASSWORD env.
    --no-aft         Disable the aft tool-call hoist adaptations (File/image
                      content passthrough). Diff extraction stays enabled —
                      filediff/diff are dialect-neutral and work either way.
    --zed-git-add    Stage the agent's write/edit/apply_patch outputs from
                     the previous turn at each new user prompt
                     (`git add -- <paths>` per root session), so Zed's
                     unstaged-changes view shows only the current turn's
                     changes. Off by default — when off, no tracking and no
                     git invocations happen.
    --show-synthetic Render SYSTEM-INJECTED ('synthetic') inbox messages —
                     background bash completions, subagent-completion
                     notifications — as user message chunks, live and on
                     replay. Off by default: they are never rendered (the
                     wire still carries them; staging never reacts to them
                     either way).
    --shell-terminal Stream bash/shell tool output into an embedded terminal
                     card in the client (display-only terminal + ~1s output
                     polling until the call ends). Off by default — the
                     card takes vertical space.
    --toks           Append a footer to each completed turn: a horizontal rule
                      and the OpenCode TUI-style tok/s rate (output + reasoning
                      tokens over the provider-active time of the turn's steps,
                      one decimal). Display-only — the footer lives in the
                      client view, not in the server history, so session
                      reloads do not show it. Off by default.
    --cache-rate     Append the turn's cache hit rate to the footer: cache
                      reads over the turn's input-side tokens (fresh input +
                      cache reads + cache writes, writes count as misses),
                      one decimal — `N/A cache` when the provider reports no
                      cache or nothing was sent. Combine with --toks to render
                      both on one line. Off by default.
    --version        Print the version and exit.
    --help           Print this help and exit.

Without --attach, the connection is read from ~/.config/opencode/service.json;
if that file does not exist, the OPENCODE_URL env var is used instead (password
from the same env vars as above).

When the server is not running and the connection comes from the service file
(or nothing is configured), the bridge starts it (`opencode serve --service`,
the shared background daemon) and waits up to 30 s for it to register. An
--attach or OPENCODE_URL target is never started. A connection or start
failure is reported to the client as an initialize error instead of exiting.";

pub const CONNECTION_EXAMPLES: &str = "\
  1) service registration file (default, no flags):
       opencode-acp-bridge
     — reads ~/.config/opencode/service.json ({\"port\", \"password\", \"hostname\"});
       uses the OpenCode service default when port is omitted;
       falls back to OPENCODE_URL (see 3) when the file is absent
  2) explicit URL + password env:
       OPENCODE_PASSWORD=<password> opencode-acp-bridge --attach http://127.0.0.1:44041
  3) environment variables (used when the service file is absent):
       OPENCODE_URL=http://127.0.0.1:44041 OPENCODE_PASSWORD=<password> opencode-acp-bridge";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ConnectMode {
    ExplicitUrl(String),
    #[default]
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseOutcome {
    Run(RunOptions),
    Version,
    Help,
    Error(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunOptions {
    pub mode: ConnectMode,
    pub no_aft: bool,
    pub zed_git_add: bool,
    pub show_synthetic: bool,
    pub shell_terminal: bool,
    pub toks: bool,
    pub cache_rate: bool,
}

pub fn parse_args<I>(args: I) -> ParseOutcome
where
    I: IntoIterator<Item = String>,
{
    let mut args = args.into_iter().skip(1).peekable();
    let mut attach: Option<Option<String>> = None;
    let mut options = RunOptions::default();

    while let Some(arg) = args.next() {
        let enabled = match arg.as_str() {
            "--help" => return ParseOutcome::Help,
            "--version" => return ParseOutcome::Version,
            "--no-aft" => &mut options.no_aft,
            "--zed-git-add" => &mut options.zed_git_add,
            "--show-synthetic" => &mut options.show_synthetic,
            "--shell-terminal" => &mut options.shell_terminal,
            "--toks" => &mut options.toks,
            "--cache-rate" => &mut options.cache_rate,
            "--attach" => {
                if attach.is_some() {
                    return ParseOutcome::Error(
                        "duplicate --attach (run with --help for usage)".to_string(),
                    );
                }
                attach = Some(args.next_if(|next| !next.starts_with('-')));
                continue;
            }
            other => {
                return ParseOutcome::Error(format!(
                    "unexpected argument '{other}' (run with --help for usage)"
                ));
            }
        };
        if std::mem::replace(enabled, true) {
            return ParseOutcome::Error(format!("duplicate {arg} (run with --help for usage)"));
        }
    }

    options.mode = match attach {
        Some(Some(url)) => ConnectMode::ExplicitUrl(url),
        Some(None) => {
            return ParseOutcome::Error(
                "--attach requires a URL — omit --attach to use the default resolution (~/.config/opencode/service.json, then OPENCODE_URL), or pass --attach <url> (run with --help for usage)"
                    .to_string(),
            )
        }
        None => ConnectMode::Default,
    };
    ParseOutcome::Run(options)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> ParseOutcome {
        parse_args(args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn help_and_version_win_over_everything() {
        assert_eq!(parse(&["prog", "--help"]), ParseOutcome::Help);
        assert_eq!(parse(&["prog", "--version"]), ParseOutcome::Version);
        assert_eq!(
            parse(&["prog", "--attach", "http://x", "--help"]),
            ParseOutcome::Help
        );
        assert_eq!(
            parse(&["prog", "--attach", "--version"]),
            ParseOutcome::Version
        );
    }

    #[test]
    fn attach_with_url_is_explicit_mode() {
        assert_eq!(
            parse(&["prog", "--attach", "http://127.0.0.1:44041"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::ExplicitUrl("http://127.0.0.1:44041".into()),
                ..Default::default()
            })
        );
    }

    #[test]
    fn bare_attach_is_a_usage_error() {
        match parse(&["prog", "--attach"]) {
            ParseOutcome::Error(msg) => {
                assert!(msg.contains("--attach requires a URL"), "got {msg}");
                assert!(msg.contains("--help"), "message points at --help: {msg}");
            }
            other => panic!("expected Error, got {other:?}"),
        }
        assert_eq!(parse(&["prog", "--attach", "--help"]), ParseOutcome::Help);
    }

    #[test]
    fn no_attach_means_default_mode() {
        assert_eq!(
            parse(&["prog"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                ..Default::default()
            })
        );
    }

    #[test]
    fn flags_compose_with_or_without_attach() {
        for (flag, options) in [
            (
                "--no-aft",
                RunOptions {
                    no_aft: true,
                    ..Default::default()
                },
            ),
            (
                "--zed-git-add",
                RunOptions {
                    zed_git_add: true,
                    ..Default::default()
                },
            ),
            (
                "--shell-terminal",
                RunOptions {
                    shell_terminal: true,
                    ..Default::default()
                },
            ),
            (
                "--show-synthetic",
                RunOptions {
                    show_synthetic: true,
                    ..Default::default()
                },
            ),
            (
                "--toks",
                RunOptions {
                    toks: true,
                    ..Default::default()
                },
            ),
            (
                "--cache-rate",
                RunOptions {
                    cache_rate: true,
                    ..Default::default()
                },
            ),
        ] {
            assert_eq!(parse(&["prog", flag]), ParseOutcome::Run(options.clone()));
            assert_eq!(
                parse(&["prog", flag, "--attach", "http://x"]),
                ParseOutcome::Run(RunOptions {
                    mode: ConnectMode::ExplicitUrl("http://x".into()),
                    ..options
                })
            );
            assert!(
                matches!(parse(&["prog", "--attach", flag]), ParseOutcome::Error(msg) if msg.contains("--attach requires a URL"))
            );
        }
        assert_eq!(
            parse(&[
                "prog",
                "--no-aft",
                "--zed-git-add",
                "--show-synthetic",
                "--shell-terminal",
                "--toks",
                "--cache-rate"
            ]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: true,
                zed_git_add: true,
                show_synthetic: true,
                shell_terminal: true,
                toks: true,
                cache_rate: true
            })
        );
    }

    #[test]
    fn duplicate_flags_are_rejected() {
        for flag in [
            "--no-aft",
            "--zed-git-add",
            "--show-synthetic",
            "--shell-terminal",
            "--toks",
            "--cache-rate",
            "--attach",
        ] {
            assert!(
                matches!(parse(&["prog", flag, flag]), ParseOutcome::Error(msg) if msg.contains("duplicate")),
                "{flag}"
            );
        }
    }

    #[test]
    fn unknown_token_is_a_usage_error() {
        match parse(&["prog", "--frobnicate"]) {
            ParseOutcome::Error(msg) => {
                assert!(
                    msg.contains("--frobnicate"),
                    "message names the token: {msg}"
                );
                assert!(msg.contains("--help"), "message points at --help: {msg}");
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }
}

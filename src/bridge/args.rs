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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectMode {
    ExplicitUrl(String),
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseOutcome {
    Run(RunOptions),
    Version,
    Help,
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunOptions {
    pub mode: ConnectMode,
    pub no_aft: bool,
    pub zed_git_add: bool,
    pub show_synthetic: bool,
    pub shell_terminal: bool,
}

pub fn parse_args<I>(args: I) -> ParseOutcome
where
    I: IntoIterator<Item = String>,
{
    let mut iter = args.into_iter();
    let _prog = iter.next();
    let rest: Vec<String> = iter.collect();

    let mut attach: Option<Option<String>> = None;
    let mut no_aft = false;
    let mut zed_git_add = false;
    let mut show_synthetic = false;
    let mut shell_terminal = false;

    let mut i = 0;
    while i < rest.len() {
        match rest[i].as_str() {
            "--help" => return ParseOutcome::Help,
            "--version" => return ParseOutcome::Version,
            "--no-aft" => {
                if no_aft {
                    return ParseOutcome::Error(
                        "duplicate --no-aft (run with --help for usage)".to_string(),
                    );
                }
                no_aft = true;
            }
            "--zed-git-add" => {
                if zed_git_add {
                    return ParseOutcome::Error(
                        "duplicate --zed-git-add (run with --help for usage)".to_string(),
                    );
                }
                zed_git_add = true;
            }
            "--show-synthetic" => {
                if show_synthetic {
                    return ParseOutcome::Error(
                        "duplicate --show-synthetic (run with --help for usage)".to_string(),
                    );
                }
                show_synthetic = true;
            }
            "--shell-terminal" => {
                if shell_terminal {
                    return ParseOutcome::Error(
                        "duplicate --shell-terminal (run with --help for usage)".to_string(),
                    );
                }
                shell_terminal = true;
            }
            "--attach" => {
                if attach.is_some() {
                    return ParseOutcome::Error(
                        "duplicate --attach (run with --help for usage)".to_string(),
                    );
                }
                match rest.get(i + 1) {
                    Some(next) if !next.starts_with('-') => {
                        attach = Some(Some(next.clone()));
                        i += 1;
                    }
                    _ => attach = Some(None),
                }
            }
            other => {
                return ParseOutcome::Error(format!(
                    "unexpected argument '{other}' (run with --help for usage)"
                ));
            }
        }
        i += 1;
    }

    let mode = match attach {
        Some(Some(url)) => ConnectMode::ExplicitUrl(url),
        Some(None) => {
            return ParseOutcome::Error(
                "--attach requires a URL — omit --attach to use the default resolution (~/.config/opencode/service.json, then OPENCODE_URL), or pass --attach <url> (run with --help for usage)"
                    .to_string(),
            )
        }
        None => ConnectMode::Default,
    };
    ParseOutcome::Run(RunOptions {
        mode,
        no_aft,
        zed_git_add,
        show_synthetic,
        shell_terminal,
    })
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
                no_aft: false,
                zed_git_add: false,
                show_synthetic: false,
                shell_terminal: false,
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
        assert_eq!(
            parse(&["prog", "--attach", "--version"]),
            ParseOutcome::Version
        );
    }

    #[test]
    fn no_attach_means_default_mode() {
        assert_eq!(
            parse(&["prog"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: false,
                zed_git_add: false,
                show_synthetic: false,
                shell_terminal: false,
            })
        );
    }

    #[test]
    fn no_aft_flag_composes_with_any_attach_form() {
        assert_eq!(
            parse(&["prog", "--no-aft"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: true,
                zed_git_add: false,
                show_synthetic: false,
                shell_terminal: false,
            })
        );
        assert_eq!(
            parse(&["prog", "--no-aft", "--attach", "http://127.0.0.1:44041"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::ExplicitUrl("http://127.0.0.1:44041".into()),
                no_aft: true,
                zed_git_add: false,
                show_synthetic: false,
                shell_terminal: false,
            })
        );
        match parse(&["prog", "--attach", "--no-aft"]) {
            ParseOutcome::Error(msg) => {
                assert!(msg.contains("--attach requires a URL"), "got {msg}")
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn duplicate_no_aft_is_rejected() {
        match parse(&["prog", "--no-aft", "--no-aft"]) {
            ParseOutcome::Error(msg) => assert!(msg.contains("duplicate"), "got {msg}"),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn zed_git_add_flag_composes_with_any_attach_form() {
        assert_eq!(
            parse(&["prog", "--zed-git-add"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: false,
                zed_git_add: true,
                show_synthetic: false,
                shell_terminal: false,
            })
        );
        assert_eq!(
            parse(&[
                "prog",
                "--no-aft",
                "--zed-git-add",
                "--attach",
                "http://127.0.0.1:44041"
            ]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::ExplicitUrl("http://127.0.0.1:44041".into()),
                no_aft: true,
                zed_git_add: true,
                show_synthetic: false,
                shell_terminal: false,
            })
        );
        assert_eq!(
            parse(&["prog", "--show-synthetic", "--zed-git-add"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: false,
                zed_git_add: true,
                show_synthetic: true,
                shell_terminal: false,
            })
        );
    }

    #[test]
    fn duplicate_zed_git_add_is_rejected() {
        match parse(&["prog", "--zed-git-add", "--zed-git-add"]) {
            ParseOutcome::Error(msg) => assert!(msg.contains("duplicate"), "got {msg}"),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn shell_terminal_parses_and_rejects_duplicates() {
        assert_eq!(
            parse(&["prog", "--shell-terminal"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: false,
                zed_git_add: false,
                show_synthetic: false,
                shell_terminal: true,
            })
        );
        assert_eq!(
            parse(&["prog", "--shell-terminal", "--no-aft"]),
            ParseOutcome::Run(RunOptions {
                mode: ConnectMode::Default,
                no_aft: true,
                zed_git_add: false,
                show_synthetic: false,
                shell_terminal: true,
            })
        );
        match parse(&["prog", "--shell-terminal", "--shell-terminal"]) {
            ParseOutcome::Error(msg) => assert!(msg.contains("duplicate"), "got {msg}"),
            other => panic!("expected Error, got {other:?}"),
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

    #[test]
    fn duplicate_attach_is_rejected() {
        match parse(&["prog", "--attach", "--attach", "http://x"]) {
            ParseOutcome::Error(msg) => assert!(msg.contains("duplicate"), "got {msg}"),
            other => panic!("expected Error, got {other:?}"),
        }
    }
}

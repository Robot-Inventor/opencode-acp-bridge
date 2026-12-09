//! [`Supervisor`] — owns the bridge's one connection to the opencode server:
//! resolve (`~/.config/opencode/service.json` / `OPENCODE_URL` / `--attach`),
//! probe, and — when the server is not running and the connection source
//! allows it — start the shared daemon (`opencode serve --service`, the same
//! command the official SDK's `ensure()` uses) and adopt its registration.
//!
//! The supervisor starts every connection attempt lazily: the bridge serves
//! ACP immediately and runs the first resolve+probe+start at `initialize`,
//! so a failed startup reaches the ACP client as a classified error instead
//! of a silent process exit. Later connect-level failures re-run the same
//! flow and the caller retries the original call once (see `backend.rs`).
//!
//! All effects (env, filesystem, process spawn, HTTP probe) go through
//! [`SupervisorIo`], so every path is unit-testable without a live server.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::RwLock;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

use serde::Deserialize;
use thiserror::Error;

use super::args::ConnectMode;
use super::config::{ConfigError, ConnectionConfig, EnvLike, RealEnv, resolve_config};
use super::probe::{ProbeError, probe_server};
use crate::opencode::api::{ApiError, OpencodeClient};

/// Send + 'static boxed future (the supervisor is shared across tasks).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How often the start wait loop checks the daemon's registration.
const START_POLL_INTERVAL: Duration = Duration::from_millis(300);
/// Longest the bridge waits for a spawned daemon to become reachable
/// (`opencode` cold start is ~8 s — the budget leaves generous headroom).
const START_BUDGET: Duration = Duration::from_secs(30);

/// The shared daemon's registration file shape
/// (`$XDG_STATE_HOME/opencode/service.json`, default `~/.local/state` —
/// the same paths on every platform; this is the file opencode's own
/// `discover()` reads to find and authenticate to the server).
#[derive(Debug, Clone)]
pub struct Registration {
    /// Where the registration was read from (for messages and logs).
    pub path: String,
    /// Server root, e.g. `http://127.0.0.1:28894` (never with `/api`).
    pub url: String,
    /// The daemon's password; optional on the wire — when absent the
    /// resolved config's password is the fallback.
    pub password: Option<String>,
}

/// Failure to bring the connection up; every message is user-facing (the
/// initialize error and per-call recovery errors both carry it verbatim).
#[derive(Debug, Clone, Error)]
pub enum SupervisorError {
    /// The server is unreachable (or the setup is unusable) and no start
    /// attempt was made — disallowed for this source, or unnecessary
    /// (credentials rejected, broken config, unreachable pinned client).
    #[error("{message}")]
    Unavailable { message: String },
    /// A start attempt ran and failed. `probe` is why the server was judged
    /// down; `attempt` is what the start attempt itself reported.
    #[error("{probe}; tried starting one (`opencode serve --service`) but: {attempt}")]
    StartFailed { probe: String, attempt: String },
}

/// The injectable effects boundary: everything the supervisor does that a
/// unit test must control (env, registration file, daemon spawn, probe).
pub trait SupervisorIo: Send + Sync {
    /// Environment access (env vars + home dir) for connection resolution.
    fn env(&self) -> &dyn EnvLike;
    /// Read the daemon registration; `None` = absent or unreadable.
    fn read_registration(&self) -> Option<Registration>;
    /// Spawn `opencode serve --service`, detached (the daemon outlives the
    /// bridge — it is the shared server). `Err` carries the user-facing reason.
    fn spawn_daemon(&self) -> Result<(), String>;
    /// Probe a candidate connection (`GET /api/config` with basic auth).
    fn probe(&self, url: &str, password: &str) -> BoxFuture<'_, Result<(), ProbeError>>;
    /// (poll interval, give-up budget) for the start wait loop.
    fn start_timing(&self) -> (Duration, Duration);
}

/// The production effects: real env, real filesystem, real daemon spawn,
/// real HTTP probe.
pub struct RealSupervisorIo;

impl SupervisorIo for RealSupervisorIo {
    fn env(&self) -> &dyn EnvLike {
        &RealEnv
    }

    fn read_registration(&self) -> Option<Registration> {
        read_registration(self.env())
    }

    fn spawn_daemon(&self) -> Result<(), String> {
        spawn_daemon()
    }

    fn probe(&self, url: &str, password: &str) -> BoxFuture<'_, Result<(), ProbeError>> {
        Box::pin(probe_candidate(url.to_string(), password.to_string()))
    }

    fn start_timing(&self) -> (Duration, Duration) {
        (START_POLL_INTERVAL, START_BUDGET)
    }
}

/// `$XDG_STATE_HOME/opencode/service.json` (default `~/.local/state`) —
/// no platform branch: opencode resolves it identically everywhere.
fn registration_path(env: &dyn EnvLike) -> Option<PathBuf> {
    let root = env
        .get("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| env.home_dir().map(|home| home.join(".local").join("state")))?;
    Some(root.join("opencode").join("service.json"))
}

/// The registration file's wire shape (`{url, password, pid, version}` —
/// the discovery contract; unknown fields are ignored).
#[derive(Debug, Deserialize)]
struct RegistrationFile {
    url: String,
    #[serde(default)]
    password: Option<String>,
}

fn read_registration(env: &dyn EnvLike) -> Option<Registration> {
    let path = registration_path(env)?;
    let text = std::fs::read_to_string(&path).ok()?;
    let file: RegistrationFile = serde_json::from_str(&text).ok()?;
    Some(Registration {
        path: path.display().to_string(),
        url: file.url,
        password: file.password,
    })
}

/// Spawn `opencode serve --service` — the daemon mode that registers itself
/// (the official SDK's `ensure()` command). stdout/stderr are nulled: the
/// daemon logs to its own files, and the child must outlive this process.
fn spawn_daemon() -> Result<(), String> {
    const NOT_FOUND: &str = "the `opencode` executable was not found on PATH; install opencode \
         or start the server manually with `opencode serve --service`";
    let path = which::which("opencode").map_err(|_| NOT_FOUND.to_string())?;
    // Windows: CreateProcess runs .exe only — .cmd/.bat shims need `cmd /c`.
    let script = matches!(
        path.extension().and_then(|e| e.to_str()),
        Some("cmd" | "bat")
    );
    let mut cmd = if script {
        let mut cmd = tokio::process::Command::new("cmd");
        cmd.arg("/c").arg(&path);
        cmd
    } else {
        tokio::process::Command::new(&path)
    };
    cmd.args(["serve", "--service"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    cmd.spawn()
        .map(|_| ())
        .map_err(|e| format!("could not start `{}`: {e}", path.display()))
}

/// Probe a candidate connection: build a client and run the startup probe.
async fn probe_candidate(url: String, password: String) -> Result<(), ProbeError> {
    let client = OpencodeClient::new(&url, &password).map_err(|e| match e {
        ApiError::BadBase { given, detail } => ProbeError::Other {
            url: given,
            detail: format!("invalid server URL: {detail}"),
        },
        e => ProbeError::Other {
            url: url.clone(),
            detail: e.to_string(),
        },
    })?;
    probe_server(&client, &url).await
}

/// One established connection: the client plus its config (the config is
/// what probing and messages need — the client keeps only wire state).
#[derive(Debug, Clone)]
struct ActiveConnection {
    config: ConnectionConfig,
    client: OpencodeClient,
}

/// Owns the bridge's connection (see module docs). `initialize` and every
/// recovered backend call funnel through [`Self::ensure_ready`].
pub struct Supervisor {
    /// How to resolve the connection; `None` pins a fixed client and never
    /// resolves or starts anything.
    mode: Option<ConnectMode>,
    io: Box<dyn SupervisorIo>,
    state: RwLock<Option<ActiveConnection>>,
    /// Single-flight for start attempts: concurrent callers wait for the
    /// in-flight attempt instead of spawning competing daemons.
    start_lock: tokio::sync::Mutex<Option<Result<(), SupervisorError>>>,
}

impl Supervisor {
    /// Production supervisor: resolve per the connection mode; auto-start is
    /// allowed for the default (service-file) setup only.
    pub fn new(mode: ConnectMode) -> Self {
        Self::with_io(mode, Box::new(RealSupervisorIo))
    }

    /// Pin a pre-established client: never resolve, never start (in-process
    /// tests and e2e against a server they manage themselves).
    pub fn pinned(client: OpencodeClient) -> Self {
        let config = ConnectionConfig {
            base_url: client.base_url().to_string(),
            password: client.password().to_string(),
            source: "pinned".to_string(),
        };
        Self {
            mode: None,
            io: Box::new(RealSupervisorIo),
            state: RwLock::new(Some(ActiveConnection { config, client })),
            start_lock: tokio::sync::Mutex::new(None),
        }
    }

    /// Supervisor with injected effects (unit tests).
    pub fn with_io(mode: ConnectMode, io: Box<dyn SupervisorIo>) -> Self {
        Self {
            mode: Some(mode),
            io,
            state: RwLock::new(None),
            start_lock: tokio::sync::Mutex::new(None),
        }
    }

    /// Snapshot of the current client (`OpencodeClient` is cheap to clone).
    pub fn client(&self) -> Option<OpencodeClient> {
        self.state
            .read()
            .expect("state lock")
            .as_ref()
            .map(|c| c.client.clone())
    }

    /// Bring the connection up. Idempotent and concurrent-safe:
    ///
    /// 1. an established connection that still answers wins immediately;
    /// 2. a resolution that probes OK is adopted;
    /// 3. an unreachable resolution triggers a start attempt when the source
    ///    allows it (default service-file setup, or nothing configured);
    /// 4. credentials/status failures and broken configs are terminal —
    ///    a started daemon cannot fix them.
    pub async fn ensure_ready(&self) -> Result<(), SupervisorError> {
        let mut attempt = match self.start_lock.try_lock() {
            Ok(lock) => lock,
            Err(_) => {
                let lock = self.start_lock.lock().await;
                if let Some(result) = lock.as_ref() {
                    return result.clone();
                }
                lock
            }
        };
        *attempt = None;
        let (_, budget) = self.io.start_timing();
        let deadline = Instant::now() + budget;
        let result = timeout_at(deadline, self.connect(deadline))
            .await
            .unwrap_or_else(|_| {
                Err(SupervisorError::Unavailable {
                    message: format!(
                        "OpenCode readiness timed out after {}s; check `opencode service status`",
                        budget.as_secs()
                    ),
                })
            });
        *attempt = Some(result.clone());
        result
    }

    async fn connect(&self, deadline: Instant) -> Result<(), SupervisorError> {
        if let Some(conn) = self.current() {
            match self
                .io
                .probe(&conn.config.base_url, &conn.config.password)
                .await
            {
                Ok(()) => return Ok(()),
                // The server answers — starting another daemon would fight it
                // for the single-writer lease and fix nothing anyway.
                Err(e)
                    if !conn.config.from_service_file()
                        || !matches!(e, ProbeError::Unreachable { .. }) =>
                {
                    return Err(SupervisorError::Unavailable {
                        message: e.to_string(),
                    });
                }
                Err(_) => {}
            }
        }
        let Some(mode) = self.mode.as_ref() else {
            return Err(SupervisorError::Unavailable {
                message: "the opencode server is not reachable and this bridge has no connection \
                          source to (re)resolve or restart"
                    .to_string(),
            });
        };
        match resolve_config(mode, self.io.env()) {
            Ok(cfg) => match self.io.probe(&cfg.base_url, &cfg.password).await {
                Ok(()) => self.adopt(cfg),
                Err(e) if !matches!(e, ProbeError::Unreachable { .. }) => {
                    Err(SupervisorError::Unavailable {
                        message: e.to_string(),
                    })
                }
                Err(e) => self.start_if_allowed(&cfg, e, deadline).await,
            },
            // Nothing on disk or env — the freshly started daemon (which needs
            // no configuration) is the only possible connection; the default
            // mode always allows the attempt.
            Err(ConfigError::NoConfig { .. }) => {
                let probe = "no opencode connection is configured \
                     (no ~/.config/opencode/service.json, no OPENCODE_URL)"
                    .to_string();
                self.run_start_attempt(None, probe, deadline).await
            }
            // Present-but-broken file, or missing password: terminal.
            Err(e) => Err(SupervisorError::Unavailable {
                message: e.to_string(),
            }),
        }
    }

    fn current(&self) -> Option<ActiveConnection> {
        self.state.read().expect("state lock").clone()
    }

    /// Establish the connection state (client built from the config).
    fn adopt(&self, cfg: ConnectionConfig) -> Result<(), SupervisorError> {
        let client = OpencodeClient::new(&cfg.base_url, &cfg.password).map_err(|e| {
            SupervisorError::Unavailable {
                message: format!("invalid opencode server URL `{}`: {e}", cfg.base_url),
            }
        })?;
        tracing::info!(base_url = %cfg.base_url, source = %cfg.source, "opencode server connection established");
        *self.state.write().expect("state lock") = Some(ActiveConnection {
            config: cfg,
            client,
        });
        Ok(())
    }

    /// Start attempt gate: only the default service-file setup may spawn the
    /// daemon — `--attach` and `OPENCODE_URL` name an explicit target the
    /// bridge must not silently replace with a local daemon.
    async fn start_if_allowed(
        &self,
        cfg: &ConnectionConfig,
        probe: ProbeError,
        deadline: Instant,
    ) -> Result<(), SupervisorError> {
        if !cfg.from_service_file() {
            return Err(SupervisorError::Unavailable {
                message: format!(
                    "{probe}; the connection comes from {} — the bridge only starts a server for \
                     the default service-file setup, start/restart it manually and retry",
                    cfg.source,
                ),
            });
        }
        self.run_start_attempt(Some(cfg.clone()), probe.to_string(), deadline)
            .await
    }

    /// One start attempt: spawn the daemon, poll its registration until the
    /// budget runs out, adopt the registered connection. Single-flight —
    /// concurrent callers wait, then find the connection established (or
    /// share this failure).
    async fn run_start_attempt(
        &self,
        cfg: Option<ConnectionConfig>,
        mut probe: String,
        deadline: Instant,
    ) -> Result<(), SupervisorError> {
        // A caller that waited on the lock may find the work already done.
        if let Some(conn) = self.current() {
            if self
                .io
                .probe(&conn.config.base_url, &conn.config.password)
                .await
                .is_ok()
            {
                return Ok(());
            }
        }
        if let Some(cfg) = &cfg {
            match self.io.probe(&cfg.base_url, &cfg.password).await {
                Ok(()) => return self.adopt(cfg.clone()),
                Err(e) if !matches!(e, ProbeError::Unreachable { .. }) => {
                    return Err(SupervisorError::Unavailable {
                        message: e.to_string(),
                    });
                }
                Err(e) => probe = e.to_string(),
            }
        }

        let (poll, budget) = self.io.start_timing();
        if let Some(reg) = self.io.read_registration() {
            let password = reg
                .password
                .or_else(|| cfg.as_ref().map(|c| c.password.clone()))
                .unwrap_or_default();
            if matches!(
                timeout_at(
                    (Instant::now() + Duration::from_secs(2)).min(deadline),
                    self.io.probe(&reg.url, &password)
                )
                .await,
                Ok(Ok(()))
            ) {
                return self.adopt(ConnectionConfig {
                    base_url: reg.url,
                    password,
                    source: reg.path,
                });
            }
        }
        if let Err(attempt) = self.io.spawn_daemon() {
            return Err(SupervisorError::StartFailed { probe, attempt });
        }
        tracing::info!(
            "opencode server not running — started `opencode serve --service`, waiting for it to register"
        );

        loop {
            if let Some(reg) = self.io.read_registration() {
                let password = reg
                    .password
                    .clone()
                    .or_else(|| cfg.as_ref().map(|c| c.password.clone()))
                    .unwrap_or_default();
                match timeout_at(deadline, self.io.probe(&reg.url, &password)).await {
                    Ok(Ok(())) => {
                        return self.adopt(ConnectionConfig {
                            base_url: reg.url.clone(),
                            password,
                            source: format!("{} (registration)", reg.path),
                        });
                    }
                    // The daemon is still settling; keep polling until the budget.
                    Ok(Err(ProbeError::Unreachable { .. })) | Err(_) => {}
                    Ok(Err(e)) => {
                        return Err(SupervisorError::StartFailed {
                            probe,
                            attempt: format!(
                                "the registered server answered but the probe failed: {e}"
                            ),
                        });
                    }
                }
            }
            if Instant::now() >= deadline {
                return Err(SupervisorError::StartFailed {
                    probe,
                    attempt: format!(
                        "the server did not become ready within {}s; check `opencode service status`",
                        budget.as_secs()
                    ),
                });
            }
            tokio::time::sleep_until((Instant::now() + poll).min(deadline)).await;
        }
    }
}

/// Injectable fakes + fixture helpers shared by the bridge-lane tests (the
/// supervisor here; the backend's recovery wrapper in `backend.rs`).
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use crate::bridge::config::MapEnv;
    use std::collections::VecDeque;
    use std::path::Path;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A fresh isolated home dir per test (cargo runs tests in parallel).
    pub(crate) fn temp_home(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("acp-bridge-sup-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir temp home");
        dir
    }

    pub(crate) fn write_service_file(home: &Path, json: &str) {
        let path = Path::new(".config").join("opencode").join("service.json");
        let path = home.join(path);
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir config dir");
        std::fs::write(&path, json).expect("write service.json");
    }

    /// What the next probe call answers (the last outcome repeats).
    #[derive(Debug, Clone, Copy, PartialEq)]
    pub(crate) enum FakeProbe {
        Ok,
        Unreachable,
        Auth,
    }

    pub(crate) struct FakeIo {
        env: MapEnv,
        probes: Mutex<VecDeque<FakeProbe>>,
        spawn_outcomes: Mutex<VecDeque<Result<(), String>>>,
        pub(crate) spawn_calls: Arc<AtomicUsize>,
        /// Registration that appears when the daemon "starts".
        registration_on_spawn: Option<Registration>,
        registration: Mutex<Option<Registration>>,
        timing: (Duration, Duration),
    }

    impl FakeIo {
        pub(crate) fn new(env: MapEnv, probes: &[FakeProbe]) -> Self {
            Self {
                env,
                probes: Mutex::new(probes.iter().copied().collect()),
                spawn_outcomes: Mutex::new(VecDeque::new()),
                spawn_calls: Arc::new(AtomicUsize::new(0)),
                registration_on_spawn: None,
                registration: Mutex::new(None),
                timing: (Duration::from_millis(10), Duration::from_millis(200)),
            }
        }

        pub(crate) fn with_spawn(mut self, outcome: Result<(), String>) -> Self {
            self.spawn_outcomes
                .get_mut()
                .expect("spawn outcomes")
                .push_back(outcome);
            self
        }

        pub(crate) fn with_registration(mut self, registration: Registration) -> Self {
            self.registration_on_spawn = Some(registration);
            self
        }
    }

    impl SupervisorIo for FakeIo {
        fn env(&self) -> &dyn EnvLike {
            &self.env
        }

        fn read_registration(&self) -> Option<Registration> {
            self.registration.lock().expect("registration lock").clone()
        }

        fn spawn_daemon(&self) -> Result<(), String> {
            self.spawn_calls.fetch_add(1, Ordering::SeqCst);
            let outcomes = self.spawn_outcomes.lock().expect("spawn outcomes");
            let outcome = outcomes.back().cloned().unwrap_or(Ok(()));
            if outcome.is_ok() {
                *self.registration.lock().expect("registration lock") =
                    self.registration_on_spawn.clone();
            }
            outcome
        }

        fn probe(&self, url: &str, _password: &str) -> BoxFuture<'_, Result<(), ProbeError>> {
            let mut probes = self.probes.lock().expect("probes lock");
            let outcome = probes.front().copied().unwrap_or(FakeProbe::Ok);
            if probes.len() > 1 {
                probes.pop_front();
            }
            drop(probes);
            let result = match outcome {
                FakeProbe::Ok => Ok(()),
                FakeProbe::Unreachable => Err(ProbeError::Unreachable {
                    url: url.to_string(),
                    detail: "connection refused (fake)".to_string(),
                }),
                FakeProbe::Auth => Err(ProbeError::Auth {
                    url: url.to_string(),
                    status: 401,
                    detail: "unauthorized (fake)".to_string(),
                }),
            };
            Box::pin(async move { result })
        }

        fn start_timing(&self) -> (Duration, Duration) {
            self.timing
        }
    }

    pub(crate) fn registration(url: &str, password: &str) -> Registration {
        Registration {
            path: "fake-state/opencode/service.json".to_string(),
            url: url.to_string(),
            password: Some(password.to_string()),
        }
    }

    pub(crate) fn env_with_service_file(home: PathBuf) -> MapEnv {
        write_service_file(
            &home,
            r#"{"port":47779,"password":"pw","hostname":"127.0.0.1"}"#,
        );
        MapEnv::new([], Some(home))
    }

    pub(crate) fn env_with_open_url() -> MapEnv {
        MapEnv::new(
            [
                (
                    "OPENCODE_URL".to_string(),
                    "http://127.0.0.1:44041".to_string(),
                ),
                ("OPENCODE_PASSWORD".to_string(), "pw".to_string()),
            ],
            Some(temp_home("sup-openurl")),
        )
    }

    pub(crate) fn connect_mode_env() -> MapEnv {
        MapEnv::new([("OPENCODE_PASSWORD".to_string(), "pw".to_string())], None)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{
        FakeIo, FakeProbe, connect_mode_env, env_with_open_url, env_with_service_file,
        registration, temp_home, write_service_file,
    };
    use super::*;
    use crate::bridge::config::MapEnv;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    fn start_error_text(supervisor: &Supervisor) -> String {
        let err = tokio::runtime::Runtime::new()
            .expect("rt")
            .block_on(supervisor.ensure_ready())
            .expect_err("ensure_ready must fail");
        err.to_string()
    }

    #[test]
    fn service_file_setup_starts_daemon_and_adopts_registration() {
        let reg = registration("http://127.0.0.1:48111", "reg-pw");
        let io = FakeIo::new(
            env_with_service_file(temp_home("sup-file")),
            &[
                FakeProbe::Unreachable,
                FakeProbe::Unreachable,
                FakeProbe::Ok,
            ],
        )
        .with_registration(reg.clone());
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        tokio::runtime::Runtime::new()
            .expect("rt")
            .block_on(supervisor.ensure_ready())
            .expect("auto-start succeeds");

        let client = supervisor.client().expect("connection established");
        assert_eq!(client.base_url(), reg.url, "the registration wins");
        assert_eq!(client.password(), "reg-pw");
    }

    #[test]
    fn no_config_setup_starts_daemon_from_registration() {
        let reg = registration("http://127.0.0.1:28894", "daemon-pw");
        let io = FakeIo::new(
            MapEnv::new([], Some(temp_home("sup-nocfg"))),
            &[FakeProbe::Ok],
        )
        .with_registration(reg.clone());
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        tokio::runtime::Runtime::new()
            .expect("rt")
            .block_on(supervisor.ensure_ready())
            .expect("auto-start succeeds without any configuration");

        let client = supervisor.client().expect("connection established");
        assert_eq!(client.base_url(), reg.url);
        assert_eq!(client.password(), "daemon-pw");
    }

    #[test]
    fn start_attempt_times_out_without_a_registration() {
        let io = FakeIo::new(
            env_with_service_file(temp_home("sup-timeout")),
            &[FakeProbe::Unreachable],
        );
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("did not become ready within"),
            "timeout surfaces: {text}"
        );
        assert!(
            text.contains("tried starting one"),
            "the start attempt is reported: {text}"
        );
        assert!(supervisor.client().is_none(), "nothing adopted");
    }

    #[tokio::test]
    async fn concurrent_readiness_requests_share_failed_start() {
        let io = FakeIo::new(MapEnv::new([], None), &[]);
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let (first, second) = tokio::join!(supervisor.ensure_ready(), supervisor.ensure_ready());

        let first = first.expect_err("no daemon registered");
        let second = second.expect_err("no daemon registered");
        assert_eq!(first.to_string(), second.to_string());
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 1);

        supervisor
            .ensure_ready()
            .await
            .expect_err("daemon is still unavailable");
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn missing_binary_reports_the_start_failure() {
        let io = FakeIo::new(
            env_with_service_file(temp_home("sup-nobin")),
            &[FakeProbe::Unreachable],
        )
        .with_spawn(Err(
            "the `opencode` executable was not found on PATH".to_string()
        ));
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("not found on PATH"),
            "spawn error surfaces: {text}"
        );
        assert!(
            text.contains("opencode serve --service"),
            "guidance included: {text}"
        );
    }

    #[test]
    fn explicit_attach_never_starts_a_server() {
        let io = FakeIo::new(connect_mode_env(), &[FakeProbe::Unreachable]);
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let supervisor = Supervisor::with_io(
            ConnectMode::ExplicitUrl("http://127.0.0.1:44041".to_string()),
            Box::new(io),
        );

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("--attach http://127.0.0.1:44041"),
            "the source is named: {text}"
        );
        assert!(
            text.contains("start/restart it manually"),
            "manual-start guidance: {text}"
        );
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 0, "no daemon spawned");
    }

    #[test]
    fn opencode_url_env_never_starts_a_server() {
        let io = FakeIo::new(env_with_open_url(), &[FakeProbe::Unreachable]);
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("OPENCODE_URL=http://127.0.0.1:44041"),
            "the env source is named: {text}"
        );
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 0, "no daemon spawned");
    }

    #[test]
    fn rejected_credentials_do_not_start_a_server() {
        let io = FakeIo::new(
            env_with_service_file(temp_home("sup-auth")),
            &[FakeProbe::Auth],
        );
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("rejected the credentials"),
            "auth classification surfaces: {text}"
        );
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 0, "no daemon spawned");
    }

    #[test]
    fn broken_service_file_is_terminal() {
        let home = temp_home("sup-broken");
        write_service_file(&home, "{not json");
        let io = FakeIo::new(MapEnv::new([], Some(home)), &[]);
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("not valid JSON"),
            "config error surfaces: {text}"
        );
        assert_eq!(spawn_calls.load(Ordering::SeqCst), 0, "no daemon spawned");
    }

    #[test]
    fn registered_but_unhealthy_server_reports_the_probe_failure() {
        let reg = registration("http://127.0.0.1:28894", "daemon-pw");
        let io = FakeIo::new(
            MapEnv::new([], Some(temp_home("sup-unhealthy"))),
            &[FakeProbe::Auth],
        )
        .with_registration(reg);
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        let text = start_error_text(&supervisor);
        assert!(
            text.contains("answered but the probe failed"),
            "unhealthy registration surfaces: {text}"
        );
        assert!(supervisor.client().is_none(), "nothing adopted");
    }

    #[test]
    fn established_connection_short_circuits_start_attempts() {
        let io = FakeIo::new(
            env_with_service_file(temp_home("sup-short")),
            &[FakeProbe::Ok],
        );
        let spawn_calls = Arc::clone(&io.spawn_calls);
        let supervisor = Supervisor::with_io(ConnectMode::Default, Box::new(io));

        tokio::runtime::Runtime::new()
            .expect("rt")
            .block_on(supervisor.ensure_ready())
            .expect("first establish");
        tokio::runtime::Runtime::new()
            .expect("rt")
            .block_on(supervisor.ensure_ready())
            .expect("second call finds the live connection");

        assert_eq!(spawn_calls.load(Ordering::SeqCst), 0, "no daemon spawned");
    }
}

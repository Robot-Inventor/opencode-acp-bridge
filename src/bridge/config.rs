use std::collections::HashMap;
use std::io;
use std::path::PathBuf;

use serde::Deserialize;
use thiserror::Error;

use super::args::{CONNECTION_EXAMPLES, ConnectMode};

pub const PASSWORD_ENV_VARS: [&str; 2] = ["OPENCODE_PASSWORD", "OPENCODE_SERVER_PASSWORD"];
pub const URL_ENV_VAR: &str = "OPENCODE_URL";
pub const SERVICE_FILE_REL: [&str; 3] = [".config", "opencode", "service.json"];

pub const SERVICE_FILE_STALE_HINT: &str = "note: a running opencode server keeps its OLD port/password registration on disk; \
     if the file looks stale, restart the server (or pass --attach <url> explicitly)";

#[derive(Debug, Clone)]
pub struct ConnectionConfig {
    pub base_url: String,
    pub password: String,
    pub source: String,
}

impl ConnectionConfig {
    pub fn from_service_file(&self) -> bool {
        !self.source.starts_with("OPENCODE_URL=") && !self.source.starts_with("--attach ")
    }
}

pub trait EnvLike {
    fn get(&self, key: &str) -> Option<String>;
    fn home_dir(&self) -> Option<PathBuf>;
}

pub struct RealEnv;

impl EnvLike for RealEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }

    fn home_dir(&self) -> Option<PathBuf> {
        std::env::home_dir()
    }
}

#[derive(Debug, Clone)]
pub struct MapEnv {
    pub vars: HashMap<String, String>,
    pub home: Option<PathBuf>,
}

impl MapEnv {
    pub fn new(vars: impl IntoIterator<Item = (String, String)>, home: Option<PathBuf>) -> Self {
        Self {
            vars: vars.into_iter().collect(),
            home,
        }
    }
}

impl EnvLike for MapEnv {
    fn get(&self, key: &str) -> Option<String> {
        self.vars.get(key).cloned()
    }

    fn home_dir(&self) -> Option<PathBuf> {
        self.home.clone()
    }
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error(
        "no connection configuration found.\n\
         Pass one of:\n{examples}\n\
         (run with --help for the full usage)"
    )]
    NoConfig { examples: String },
    #[error("password missing for {mode}: set OPENCODE_PASSWORD or OPENCODE_SERVER_PASSWORD")]
    MissingPassword { mode: String },
    #[error("service file {path} not found or unreadable: {source}")]
    ServiceFileIo { path: String, source: io::Error },
    #[error("service file {path} is not valid JSON: {source}")]
    ServiceFileJson {
        path: String,
        source: serde_json::Error,
    },
}

pub fn resolve_config(
    mode: &ConnectMode,
    env: &dyn EnvLike,
) -> Result<ConnectionConfig, ConfigError> {
    match mode {
        ConnectMode::ExplicitUrl(url) => {
            let password = find_password(env).ok_or_else(|| ConfigError::MissingPassword {
                mode: format!("--attach {url}"),
            })?;
            Ok(ConnectionConfig {
                base_url: url.clone(),
                password,
                source: format!("--attach {url}"),
            })
        }

        ConnectMode::Default => match resolve_service_file(env) {
            ServiceFileOutcome::Resolved(cfg) => Ok(cfg),
            // Absent (not found / HOME unset): the env fallback is the point
            // of the default mode.
            ServiceFileOutcome::NoHome | ServiceFileOutcome::Missing => resolve_from_env(env),
            // Present but broken: surface it — do not mask a corrupt registration.
            ServiceFileOutcome::Failed(e) => Err(e),
        },
    }
}

fn find_password(env: &dyn EnvLike) -> Option<String> {
    PASSWORD_ENV_VARS.iter().find_map(|key| env.get(key))
}

fn resolve_from_env(env: &dyn EnvLike) -> Result<ConnectionConfig, ConfigError> {
    let url = env.get(URL_ENV_VAR).ok_or_else(|| ConfigError::NoConfig {
        examples: CONNECTION_EXAMPLES.to_string(),
    })?;
    let password = find_password(env).ok_or_else(|| ConfigError::MissingPassword {
        mode: format!("OPENCODE_URL={url}"),
    })?;
    Ok(ConnectionConfig {
        base_url: url.clone(),
        password,
        source: format!("OPENCODE_URL={url}"),
    })
}

#[derive(Debug, Deserialize)]
struct ServiceFile {
    #[serde(default = "default_service_port")]
    port: u16,
    password: String,
    #[serde(default, alias = "host")]
    hostname: Option<String>,
}

fn default_service_port() -> u16 {
    if cfg!(windows) { 28894 } else { 49374 }
}

#[derive(Debug)]
enum ServiceFileOutcome {
    Resolved(ConnectionConfig),
    NoHome,
    Missing,
    Failed(ConfigError),
}

fn resolve_service_file(env: &dyn EnvLike) -> ServiceFileOutcome {
    let Some(home) = env.home_dir() else {
        return ServiceFileOutcome::NoHome;
    };
    let path = SERVICE_FILE_REL.iter().fold(home, |p, part| p.join(part));
    let path_s = path.display().to_string();

    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(source) if source.kind() == io::ErrorKind::NotFound => {
            return ServiceFileOutcome::Missing;
        }
        Err(source) => {
            return ServiceFileOutcome::Failed(ConfigError::ServiceFileIo {
                path: path_s,
                source,
            });
        }
    };
    let file: ServiceFile = match serde_json::from_str(&text) {
        Ok(file) => file,
        Err(source) => {
            return ServiceFileOutcome::Failed(ConfigError::ServiceFileJson {
                path: path_s,
                source,
            });
        }
    };

    // `opencode serve --hostname 0.0.0.0` registers 0.0.0.0, which is not
    // connectable from a client — map it to loopback.
    let hostname = match file.hostname.as_deref() {
        Some("0.0.0.0") => "127.0.0.1".to_string(),
        Some(h) => h.to_string(),
        None => "127.0.0.1".to_string(),
    };
    ServiceFileOutcome::Resolved(ConnectionConfig {
        base_url: format!("http://{hostname}:{}", file.port),
        password: file.password,
        source: path_s,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn temp_home(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("acp-bridge-cfg-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir temp home");
        dir
    }

    fn write_service_file(home: &Path, json: &str) -> PathBuf {
        let path = SERVICE_FILE_REL
            .iter()
            .fold(home.to_path_buf(), |p, part| p.join(part));
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("mkdir .config/opencode");
        }
        std::fs::write(&path, json).expect("write service.json");
        path
    }

    #[test]
    fn explicit_url_needs_a_password_env() {
        let env = MapEnv::new([], None);
        let err = resolve_config(&ConnectMode::ExplicitUrl("http://h:1".into()), &env)
            .expect_err("password must come from env");
        let msg = err.to_string();
        assert!(
            msg.contains("OPENCODE_PASSWORD") && msg.contains("OPENCODE_SERVER_PASSWORD"),
            "{msg}"
        );
    }

    #[test]
    fn password_env_preference_and_fallback() {
        let mut vars = HashMap::new();
        vars.insert("OPENCODE_PASSWORD".into(), "primary".into());
        vars.insert("OPENCODE_SERVER_PASSWORD".into(), "secondary".into());
        let env = MapEnv::new(vars, None);
        let cfg =
            resolve_config(&ConnectMode::ExplicitUrl("http://h:1".into()), &env).expect("resolves");
        assert_eq!(cfg.password, "primary", "OPENCODE_PASSWORD wins");

        let env2 = MapEnv::new(
            [(
                "OPENCODE_SERVER_PASSWORD".to_string(),
                "secondary".to_string(),
            )],
            None,
        );
        let cfg2 = resolve_config(&ConnectMode::ExplicitUrl("http://h:1".into()), &env2)
            .expect("resolves");
        assert_eq!(cfg2.password, "secondary");
    }

    #[test]
    fn default_mode_falls_back_to_env_without_home() {
        let env = MapEnv::new(
            [
                (
                    "OPENCODE_URL".to_string(),
                    "http://127.0.0.1:44041".to_string(),
                ),
                ("OPENCODE_PASSWORD".to_string(), "pw".to_string()),
            ],
            None,
        );
        let cfg = resolve_config(&ConnectMode::Default, &env).expect("resolves");
        assert_eq!(cfg.base_url, "http://127.0.0.1:44041");
        assert_eq!(cfg.password, "pw");
        assert!(cfg.source.contains("OPENCODE_URL"));
        assert!(
            !cfg.from_service_file(),
            "env fallback is not the service file"
        );
    }

    #[test]
    fn default_mode_without_env_lists_all_options() {
        let env = MapEnv::new([], None);
        let err = resolve_config(&ConnectMode::Default, &env).expect_err("nothing configured");
        let msg = err.to_string();
        for needle in [
            "--attach http://127.0.0.1:44041",
            "service.json",
            "OPENCODE_URL",
        ] {
            assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
        }
    }

    #[test]
    fn default_mode_prefers_service_file_over_env() {
        let home = temp_home("def-file");
        let path = write_service_file(
            &home,
            r#"{"port":47779,"password":"pw","hostname":"0.0.0.0"}"#,
        );
        let env = MapEnv::new(
            [(
                "OPENCODE_URL".to_string(),
                "http://127.0.0.1:44041".to_string(),
            )],
            Some(home.clone()),
        );
        let cfg = resolve_config(&ConnectMode::Default, &env).expect("resolves");
        assert_eq!(cfg.base_url, "http://127.0.0.1:47779", "file wins over env");
        assert_eq!(cfg.password, "pw");
        assert_eq!(
            cfg.source,
            path.display().to_string(),
            "source names the actual path"
        );
        assert!(cfg.from_service_file());
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn default_mode_falls_back_to_env_when_file_absent() {
        let home = temp_home("def-absent");
        let env = MapEnv::new(
            [
                (
                    "OPENCODE_URL".to_string(),
                    "http://127.0.0.1:44041".to_string(),
                ),
                ("OPENCODE_PASSWORD".to_string(), "pw".to_string()),
            ],
            Some(home.clone()),
        );
        let cfg = resolve_config(&ConnectMode::Default, &env).expect("resolves");
        assert_eq!(cfg.base_url, "http://127.0.0.1:44041");
        assert_eq!(cfg.source, "OPENCODE_URL=http://127.0.0.1:44041");
        assert!(
            !cfg.from_service_file(),
            "env fallback is not the service file"
        );
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn default_mode_absent_file_and_no_env_shows_all_connection_options() {
        let home = temp_home("def-nocfg");
        let env = MapEnv::new([], Some(home.clone()));
        let err = resolve_config(&ConnectMode::Default, &env).expect_err("nothing configured");
        let msg = err.to_string();
        for needle in [
            "--attach http://127.0.0.1:44041",
            "service.json",
            "OPENCODE_URL",
        ] {
            assert!(msg.contains(needle), "expected '{needle}' in:\n{msg}");
        }
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn default_mode_corrupt_file_is_not_masked() {
        let home = temp_home("def-bad");
        write_service_file(&home, "{not json");
        let env = MapEnv::new(
            [
                (
                    "OPENCODE_URL".to_string(),
                    "http://127.0.0.1:44041".to_string(),
                ),
                ("OPENCODE_PASSWORD".to_string(), "pw".to_string()),
            ],
            Some(home.clone()),
        );
        let err = resolve_config(&ConnectMode::Default, &env).expect_err("bad json must surface");
        let msg = err.to_string();
        assert!(msg.contains("service.json"), "{msg}");
        assert!(msg.contains("not valid JSON"), "{msg}");
        assert!(
            !msg.contains("OPENCODE_URL="),
            "no env fallback for a corrupt file:\n{msg}"
        );

        write_service_file(&home, r#"{"port":null,"password":"pw"}"#);
        let err2 = resolve_config(&ConnectMode::Default, &env).expect_err("bad shape must surface");
        assert!(matches!(err2, ConfigError::ServiceFileJson { .. }));
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn service_file_happy_path_and_hostname_mapping() {
        let home = temp_home("happy");
        let path = write_service_file(
            &home,
            r#"{"port":47779,"password":"pw","hostname":"0.0.0.0"}"#,
        );
        let env = MapEnv::new([], Some(home.clone()));
        let cfg = resolve_config(&ConnectMode::Default, &env).expect("resolves");
        assert_eq!(
            cfg.base_url, "http://127.0.0.1:47779",
            "0.0.0.0 maps to loopback"
        );
        assert_eq!(cfg.password, "pw");
        assert_eq!(
            cfg.source,
            path.display().to_string(),
            "source names the actual path"
        );
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn service_file_hostname_is_optional() {
        let home = temp_home("nohost");
        write_service_file(&home, r#"{"port":44041,"password":"pw"}"#);
        let env = MapEnv::new([], Some(home.clone()));
        let cfg = resolve_config(&ConnectMode::Default, &env).expect("resolves");
        assert_eq!(cfg.base_url, "http://127.0.0.1:44041");
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn service_file_bad_json_reports_the_path() {
        let home = temp_home("badjson");
        write_service_file(&home, "{not json");
        let env = MapEnv::new([], Some(home.clone()));
        let err = resolve_config(&ConnectMode::Default, &env).expect_err("bad json");
        let msg = err.to_string();
        assert!(msg.contains("service.json"), "{msg}");
        assert!(msg.contains("not valid JSON"), "{msg}");
        std::fs::remove_dir_all(&home).expect("cleanup");
    }

    #[test]
    fn service_file_without_port_uses_the_platform_default() {
        let home = temp_home("noport");
        write_service_file(&home, r#"{"password":"pw"}"#);
        let env = MapEnv::new([], Some(home.clone()));
        let result = resolve_config(&ConnectMode::Default, &env);
        std::fs::remove_dir_all(&home).expect("cleanup");

        let expected_url = if cfg!(windows) {
            "http://127.0.0.1:28894"
        } else {
            "http://127.0.0.1:49374"
        };
        assert_eq!(result.expect("resolves").base_url, expected_url);
    }
}

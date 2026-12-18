use thiserror::Error;

use crate::opencode::api::{ApiError, OpencodeClient};

#[derive(Debug, Error)]
pub enum ProbeError {
    #[error("cannot reach the opencode server at {url}: {detail}")]
    Unreachable { url: String, detail: String },
    #[error("the opencode server at {url} rejected the credentials (HTTP {status}): {detail}")]
    Auth {
        url: String,
        status: u16,
        detail: String,
    },
    #[error("the opencode server at {url} answered HTTP {status}: {detail}")]
    Http {
        url: String,
        status: u16,
        detail: String,
    },
    #[error("connection probe failed at {url}: {detail}")]
    Other { url: String, detail: String },
}

pub fn classify_probe_error(url: &str, err: &ApiError) -> ProbeError {
    if err.is_connect_transport() {
        return ProbeError::Unreachable {
            url: url.into(),
            detail: err.to_string(),
        };
    }
    match err.http_status() {
        Some(status @ (401 | 403)) => ProbeError::Auth {
            url: url.into(),
            status,
            detail: err.to_string(),
        },
        Some(status) => ProbeError::Http {
            url: url.into(),
            status,
            detail: err.to_string(),
        },
        None => ProbeError::Other {
            url: url.into(),
            detail: err.to_string(),
        },
    }
}

pub async fn probe_server(client: &OpencodeClient, url: &str) -> Result<(), ProbeError> {
    client.info().await.map_err(|e| classify_probe_error(url, &e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::opencode::api::tests::mock_server;
    use serde_json::json;

    #[tokio::test]
    async fn probe_pings_the_global_info_endpoint() {
        let (client, server) = mock_server(vec![(
            "GET /api/info HTTP/1.1".into(),
            Some(r#"{"hostname":"127.0.0.1","version":"2.6.1"}"#.into()),
        )])
        .await;

        probe_server(&client, "http://127.0.0.1:44041")
            .await
            .expect("probe succeeds");

        server.await.unwrap();
    }

    #[tokio::test]
    async fn transport_error_is_unreachable() {
        let err = ApiError::Transport {
            method: "GET".into(),
            path: "/api/info".into(),
            source: crate::opencode::api::tests::connect_error().await,
        };
        let e = classify_probe_error("http://127.0.0.1:1", &err);
        match e {
            ProbeError::Unreachable { url, .. } => assert_eq!(url, "http://127.0.0.1:1"),
            other => panic!("expected Unreachable, got {other:?}"),
        }
    }

    #[test]
    fn http_401_is_auth() {
        let err = ApiError::Http {
            status: 401,
            method: "GET".into(),
            path: "/api/info".into(),
            body: json!({"_tag": "UnauthorizedError"}).to_string(),
        };
        match classify_probe_error("http://h:1", &err) {
            ProbeError::Auth { status, .. } => assert_eq!(status, 401),
            other => panic!("expected Auth, got {other:?}"),
        }
    }

    #[test]
    fn http_500_is_generic_http() {
        let err = ApiError::Http {
            status: 500,
            method: "GET".into(),
            path: "/api/info".into(),
            body: "boom".into(),
        };
        match classify_probe_error("http://h:1", &err) {
            ProbeError::Http { status, .. } => assert_eq!(status, 500),
            other => panic!("expected Http, got {other:?}"),
        }
    }

    #[test]
    fn decode_failure_is_other() {
        let err = ApiError::Decode {
            method: "GET".into(),
            path: "/api/info".into(),
            source: serde_json::from_str::<u32>("nope").expect_err("invalid json"),
        };
        match classify_probe_error("http://h:1", &err) {
            ProbeError::Other { url, .. } => assert_eq!(url, "http://h:1"),
            other => panic!("expected Other, got {other:?}"),
        }
    }
}

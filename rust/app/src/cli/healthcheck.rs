use anyhow::{Context, ensure};
use std::time::Duration;

pub async fn run() -> anyhow::Result<()> {
    let port = std::env::var("PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .unwrap_or(20127);
    let postgres =
        std::env::var_os("DATABASE_URL").is_some() || std::env::var_os("POSTGRES_URL").is_some();
    probe_at(&format!("http://127.0.0.1:{port}"), postgres).await
}

async fn probe_at(base: &str, postgres: bool) -> anyhow::Result<()> {
    let path = if postgres { "/ready" } else { "/api/health" };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()?;
    let response = client
        .get(format!("{base}{path}"))
        .send()
        .await
        .context("local health endpoint unavailable")?;
    ensure!(
        response.status().is_success(),
        "local health endpoint returned {}",
        response.status()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::probe_at;
    use axum::{Router, http::StatusCode, routing::get};

    #[tokio::test]
    async fn native_probe_selects_cluster_readiness_when_postgres_is_configured() {
        let app = Router::new()
            .route("/ready", get(|| async { StatusCode::OK }))
            .route(
                "/api/health",
                get(|| async { StatusCode::SERVICE_UNAVAILABLE }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        assert!(probe_at(&format!("http://{address}"), true).await.is_ok());
        assert!(probe_at(&format!("http://{address}"), false).await.is_err());
        server.abort();
    }

    #[tokio::test]
    async fn native_probe_fails_when_readiness_is_unavailable() {
        let app = Router::new()
            .route("/ready", get(|| async { StatusCode::SERVICE_UNAVAILABLE }))
            .route("/api/health", get(|| async { StatusCode::OK }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        assert!(probe_at(&format!("http://{address}"), true).await.is_err());
        assert!(probe_at(&format!("http://{address}"), false).await.is_ok());
        server.abort();
    }
}

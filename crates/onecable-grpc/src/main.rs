//! Local-only authenticated Rails RPC demonstration.
use std::{net::{IpAddr, SocketAddr}, sync::Arc, time::Duration};
use onecable::authenticated::{self, AuthConfig};
use onecable_grpc::{GrpcBackend, broker::RedisIngress};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let address: SocketAddr = std::env::var("ONECABLE_LISTEN").unwrap_or_else(|_| "127.0.0.1:8082".into()).parse()?;
    if !address.ip().is_loopback() {
        return Err("The experimental authenticated server requires a loopback listener".into());
    }
    let uri = std::env::var("ONECABLE_RAILS_RPC_URL").unwrap_or_else(|_| "http://127.0.0.1:50051".into());
    // Restrict the unencrypted RPC target to literal loopback IP addresses.
    let authority = uri.strip_prefix("http://").ok_or("RPC must use a local http:// address")?;
    let target: SocketAddr = authority.parse()?;
    if !matches!(target.ip(), IpAddr::V4(ip) if ip.is_loopback()) && !matches!(target.ip(), IpAddr::V6(ip) if ip.is_loopback()) {
        return Err("RPC target must be loopback".into());
    }
    let backend = GrpcBackend::connect_endpoint(uri, 32, Duration::from_secs(4)).await
        .map_err(|_| std::io::Error::other("Unable to connect to Rails RPC backend"))?;
    let config = AuthConfig {
        cable_url: std::env::var("ONECABLE_CABLE_URL").unwrap_or_else(|_| "http://localhost/cable".into()),
        allowed_origin: std::env::var("ONECABLE_ALLOWED_ORIGIN").unwrap_or_else(|_| "http://localhost".into()),
        allow_missing_origin: false,
    };
    let listener = tokio::net::TcpListener::bind(address).await?;
    eprintln!("Onecable authenticated local server listening at {}", listener.local_addr()?);
    if let Ok(redis_url) = std::env::var("ONECABLE_REDIS_URL") {
        let channel = std::env::var("ONECABLE_REDIS_CHANNEL").unwrap_or_else(|_| "__anycable__".into());
        let ingress = RedisIngress::connect(&redis_url, channel).await
            .map_err(std::io::Error::other)?;
        let (router, publisher) = authenticated::app(Arc::new(backend), config);
        tokio::select! {
            result = axum::serve(listener, router) => result?,
            result = ingress.run(publisher) => result.map_err(std::io::Error::other)?,
        }
    } else {
        authenticated::serve(listener, Arc::new(backend), config).await?;
    }
    Ok(())
}

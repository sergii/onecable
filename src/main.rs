use std::{error::Error, net::IpAddr};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init();
    let port: u16 = std::env::var("ONECABLE_PORT")
        .unwrap_or_else(|_| "8080".to_owned())
        .parse()?;
    let host: IpAddr = std::env::var("ONECABLE_HOST")
        .unwrap_or_else(|_| "127.0.0.1".to_owned())
        .parse()?;
    if !host.is_loopback() && std::env::var("ONECABLE_INSECURE_LAB").as_deref() != Ok("1") {
        return Err("Non-loopback binding requires ONECABLE_INSECURE_LAB=1 (local lab only)".into());
    }
    let listener = tokio::net::TcpListener::bind((host, port)).await?;
    tracing::info!(address = %listener.local_addr()?, "Onecable local demo");
    axum::serve(listener, onecable::server::app()).await?;
    Ok(())
}

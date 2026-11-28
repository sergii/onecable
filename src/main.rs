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
    let read_buffer_size = std::env::var("ONECABLE_READ_BUFFER_BYTES")
        .ok()
        .filter(|value| !value.is_empty())
        .map(|value| value.parse::<usize>())
        .transpose()?;
    if let Some(size) = read_buffer_size {
        if !(1024..=131072).contains(&size) {
            return Err("ONECABLE_READ_BUFFER_BYTES must be 1024..131072".into());
        }
    }
    tracing::info!(read_buffer_bytes = read_buffer_size.unwrap_or(onecable::server::DEFAULT_READ_BUFFER_BYTES), "WebSocket read buffer configured");
    axum::serve(listener, onecable::server::app_with_read_buffer(read_buffer_size)).await?;
    Ok(())
}

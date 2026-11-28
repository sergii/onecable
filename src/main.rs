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
    let write_buffer_size = std::env::var("ONECABLE_WRITE_BUFFER_BYTES")
        .ok()
        .filter(|value| !value.is_empty())
        .map(|value| value.parse::<usize>())
        .transpose()?;
    if write_buffer_size.is_some_and(|size| size > 131072) {
        return Err("ONECABLE_WRITE_BUFFER_BYTES must be 0..131072".into());
    }
    tracing::info!(?write_buffer_size, "WebSocket write buffer override");
    let routing_mode = match std::env::var("ONECABLE_ROUTING").as_deref() {
        Ok("indexed") | Err(std::env::VarError::NotPresent) => onecable::routing::RoutingMode::Indexed,
        Ok("indexed-low-memory") => onecable::routing::RoutingMode::IndexedLowMemory,
        Ok("indexed-small-registry") => onecable::routing::RoutingMode::IndexedSmallRegistry,
        Ok("indexed-lazy") => onecable::routing::RoutingMode::IndexedLazy,
        Ok("indexed-compact") => onecable::routing::RoutingMode::IndexedCompact,
        Ok("global") => onecable::routing::RoutingMode::Global,
        _ => return Err("ONECABLE_ROUTING must be global, indexed, indexed-compact, indexed-lazy, indexed-small-registry or indexed-low-memory".into()),
    };
    tracing::info!(?routing_mode, "Routing mode configured");
    let delivery_mode = match std::env::var("ONECABLE_DELIVERY").as_deref() {
        Ok("shared") | Err(std::env::VarError::NotPresent) => onecable::delivery::DeliveryMode::Shared,
        Ok("individual") => onecable::delivery::DeliveryMode::Individual,
        _ => return Err("ONECABLE_DELIVERY must be individual or shared".into()),
    };
    tracing::info!(?delivery_mode, "Delivery mode configured");
    let intern = match std::env::var("ONECABLE_INTERN_SUBSCRIPTIONS").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("ONECABLE_INTERN_SUBSCRIPTIONS must be 0 or 1".into()),
    };
    tracing::info!(intern, "Subscription string interning");
    let shared_heartbeat = match std::env::var("ONECABLE_SHARED_HEARTBEAT").as_deref() {
        Ok("1") => true,
        Ok("0") | Err(std::env::VarError::NotPresent) => false,
        _ => return Err("ONECABLE_SHARED_HEARTBEAT must be 0 or 1".into()),
    };
    tracing::info!(shared_heartbeat, "Shared heartbeat encoding");
    axum::serve(listener, onecable::server::app_with_heartbeat(read_buffer_size, write_buffer_size, routing_mode, delivery_mode, intern, shared_heartbeat)).await?;
    Ok(())
}

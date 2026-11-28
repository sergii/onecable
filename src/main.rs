use std::{error::Error, net::Ipv4Addr};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init();
    let port: u16 = std::env::var("ONECABLE_PORT")
        .unwrap_or_else(|_| "8080".to_owned())
        .parse()?;
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    tracing::info!(address = %listener.local_addr()?, "Onecable local demo");
    axum::serve(listener, onecable::server::app()).await?;
    Ok(())
}

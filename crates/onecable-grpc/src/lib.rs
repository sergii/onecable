//! Experimental AnyCable RPC v1 client. Used by the isolated authenticated server executable.
use std::{sync::Arc, time::Duration};
use onecable::backend::{
    Backend, BackendError, BackendFuture, CommandKind, CommandRequest, CommandResponse,
    ConnectRequest, ConnectResponse, DisconnectRequest, Environment, Status,
};
use tokio::sync::{Semaphore, OwnedSemaphorePermit};
use tonic::{transport::{Channel, Endpoint}, Request, Code};

pub mod wire {
    tonic::include_proto!("anycable");
}

const MAX_RPC_BYTES: usize = 1024 * 1024;

#[derive(Clone)]
pub struct GrpcBackend {
    client: wire::rpc_client::RpcClient<Channel>,
    permits: Arc<Semaphore>,
    timeout: Duration,
}

impl GrpcBackend {
    // Plain HTTP is for an isolated trusted network or local development only.
    // TLS and authenticated transport are required before production deployment.
    pub async fn connect_endpoint(uri: String, concurrency: usize, timeout: Duration)
        -> Result<Self, BackendError>
    {
        if concurrency == 0 || concurrency > 1024 || timeout.is_zero() || timeout > Duration::from_secs(60) {
            return Err(BackendError::InvalidResponse);
        }
        let endpoint = Endpoint::from_shared(uri).map_err(|_| BackendError::InvalidResponse)?
            .connect_timeout(timeout);
        let channel = tokio::time::timeout(timeout, endpoint.connect()).await
            .map_err(|_| BackendError::Timeout)?
            .map_err(|_| BackendError::Unavailable)?;
        Ok(Self {
            client: wire::rpc_client::RpcClient::new(channel)
                .max_decoding_message_size(MAX_RPC_BYTES)
                .max_encoding_message_size(MAX_RPC_BYTES),
            permits: Arc::new(Semaphore::new(concurrency)),
            timeout,
        })
    }

    async fn permit(&self) -> Result<OwnedSemaphorePermit, BackendError> {
        self.permits.clone().acquire_owned().await.map_err(|_| BackendError::Unavailable)
    }

    fn request<T>(&self, value: T) -> Request<T> {
        let mut request = Request::new(value);
        request.metadata_mut().insert("protov", tonic::metadata::MetadataValue::from_static("v1"));
        request.set_timeout(self.timeout);
        request
    }
}

fn environment(env: Environment) -> wire::Env {
    wire::Env {
        url: env.url, headers: env.headers.into_iter().collect(),
        cstate: env.connection_state.into_iter().collect(),
        istate: env.subscription_state.into_iter().collect(),
    }
}

fn status(value: i32) -> Result<Status, BackendError> {
    match value {
        0 => Ok(Status::Error),
        1 => Ok(Status::Success),
        2 => Ok(Status::Rejected),
        _ => Err(BackendError::InvalidResponse),
    }
}

fn rpc_error(error: tonic::Status) -> BackendError {
    // Log only status codes, never application messages or credentials.
    eprintln!("RPC transport error: {:?}", error.code());
    match error.code() {
        Code::DeadlineExceeded => BackendError::Timeout,
        // Tonic may surface its expired gRPC deadline as Cancelled.
        Code::Cancelled if error.message() == "Timeout expired" => BackendError::Timeout,
        Code::ResourceExhausted => BackendError::Unavailable,
        Code::InvalidArgument | Code::DataLoss => BackendError::InvalidResponse,
        _ => BackendError::Unavailable,
    }
}

impl Backend for GrpcBackend {
    fn connect(&self, input: ConnectRequest) -> BackendFuture<'_, ConnectResponse> {
        Box::pin(async move {
            tokio::time::timeout(self.timeout, async {
                let _permit = self.permit().await?;
                let mut client = self.client.clone();
                let output = client.connect(self.request(wire::ConnectionRequest {
                    env: Some(environment(input.environment)),
                })).await.map_err(rpc_error)?.into_inner();
                Ok(ConnectResponse {
                    status: status(output.status)?,
                    identifiers: output.identifiers,
                    transmissions: output.transmissions,
                    connection_state: output.env.unwrap_or_default().cstate.into_iter().collect(),
                })
            }).await.map_err(|_| BackendError::Timeout)?
        })
    }

    fn command(&self, input: CommandRequest) -> BackendFuture<'_, CommandResponse> {
        Box::pin(async move {
            tokio::time::timeout(self.timeout, async {
                let _permit = self.permit().await?;
                let mut client = self.client.clone();
                let command = match input.kind {
                    CommandKind::Subscribe => "subscribe",
                    CommandKind::Unsubscribe => "unsubscribe",
                    CommandKind::Perform => "message",
                };
                let output = client.command(self.request(wire::CommandMessage {
                    command: command.to_owned(), identifier: input.identifier,
                    connection_identifiers: input.connection_identifiers,
                    data: input.data, env: Some(environment(input.environment)),
                })).await.map_err(rpc_error)?.into_inner();
                let env = output.env.unwrap_or_default();
                Ok(CommandResponse {
                    status: status(output.status)?, disconnect: output.disconnect,
                    stop_all_streams: output.stop_streams, streams: output.streams,
                    stopped_streams: output.stopped_streams, transmissions: output.transmissions,
                    connection_state: env.cstate.into_iter().collect(),
                    subscription_state: env.istate.into_iter().collect(),
                })
            }).await.map_err(|_| BackendError::Timeout)?
        })
    }

    fn disconnect(&self, input: DisconnectRequest) -> BackendFuture<'_, ()> {
        Box::pin(async move {
            tokio::time::timeout(self.timeout, async {
                let _permit = self.permit().await?;
                let mut client = self.client.clone();
                // RPC v1 Disconnect carries cstate and identifiers, not a map of per-channel states.
                // Do not silently discard state: the caller must resolve callback semantics first.
                if input.subscription_states.values().any(|state| !state.is_empty()) {
                    return Err(BackendError::InvalidResponse);
                }
                let output = client.disconnect(self.request(wire::DisconnectRequest {
                    identifiers: input.identifiers, subscriptions: input.subscriptions,
                    env: Some(environment(input.environment)),
                })).await.map_err(rpc_error)?.into_inner();
                match status(output.status)? {
                    Status::Success => Ok(()),
                    _ => Err(BackendError::Unavailable),
                }
            }).await.map_err(|_| BackendError::Timeout)?
        })
    }
}

pub mod broker;

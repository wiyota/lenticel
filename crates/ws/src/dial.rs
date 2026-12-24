//! Opens WebSockets to a service.

use std::sync::Arc;
use std::time::Duration;

use lenticel_tls::public_authorities;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config, tungstenite,
};

pub(crate) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Connects to `url` within `patience`.
pub(crate) async fn dial(url: &str, patience: Duration) -> Result<Socket, tungstenite::Error> {
    let tls = public_authorities().map_err(std::io::Error::other)?;
    let connector = Connector::Rustls(Arc::new(tls));
    let connecting = connect_async_tls_with_config(url, None, true, Some(connector));
    match timeout(patience, connecting).await {
        Ok(connected) => connected.map(|(socket, _response)| socket),
        Err(elapsed) => Err(std::io::Error::from(elapsed).into()),
    }
}

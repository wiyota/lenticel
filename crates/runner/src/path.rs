//! Whether this machine reaches the services that a worker cannot do without.

use std::convert::Infallible;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use url::Url;

/// How often the services are tried again within a term while one does not answer.
const RETRIES_PER_TERM: u32 = 3;

/// The way from this machine to all of the services.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Path {
    /// It was not tried yet, or did not work the last time, which one lost packet can cause.
    Doubtful,
    Open,
    /// It did not work twice in a row.
    Cut,
}

impl Path {
    /// What is known after one more try.
    const fn after(self, tried: Tried) -> Self {
        match (self, tried) {
            (_, Tried::Answered) => Self::Open,
            (Self::Open, Tried::Silent) => Self::Doubtful,
            (Self::Doubtful | Self::Cut, Tried::Silent) => Self::Cut,
        }
    }
}

/// How a try to connect to every service ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tried {
    Answered,
    /// At least one did not take the connection in time.
    Silent,
}

/// Where a service takes connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Service {
    host: String,
    port: u16,
}

impl Service {
    /// The service at `url`, or `None` if that names no host and port.
    pub(crate) fn at(url: &str) -> Option<Self> {
        let url = Url::parse(url).ok()?;
        Some(Self {
            // Brackets around an IPv6 address are part of a URL, not of the address.
            host: url
                .host_str()?
                .trim_matches(|c| matches!(c, '[' | ']'))
                .to_owned(),
            port: url.port_or_known_default()?,
        })
    }

    /// Opens a connection and closes it again. Whether the service works beyond that is the same
    /// for every machine, so it does not matter here.
    async fn is_within(&self, limit: Duration) -> bool {
        let connecting = TcpStream::connect((self.host.as_str(), self.port));
        matches!(timeout(limit, connecting).await, Ok(Ok(_)))
    }
}

/// Tries `services` once per `term`, and more often while one does not answer.
pub(crate) async fn watch(
    services: &[Service],
    term: Duration,
    told: &watch::Sender<Path>,
) -> Infallible {
    let retry = term.checked_div(RETRIES_PER_TERM).unwrap_or(term);
    loop {
        let mut tried = Tried::Answered;
        for service in services {
            if !service.is_within(retry).await {
                tracing::debug!(?service, "no connection");
                tried = Tried::Silent;
                break;
            }
        }
        let before = *told.borrow();
        let path = before.after(tried);
        if path != before {
            tracing::info!(?path, "the way to the platform");
            let _former = told.send_replace(path);
        }
        sleep(if path == Path::Open { term } else { retry }).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_lost_try_does_not_cut_a_path() {
        let after = |tries: &[Tried]| tries.iter().fold(Path::Doubtful, |path, t| path.after(*t));
        assert_eq!(after(&[Tried::Answered]), Path::Open);
        assert_eq!(after(&[Tried::Answered, Tried::Silent]), Path::Doubtful);
        let cut = [Tried::Answered, Tried::Silent, Tried::Silent];
        assert_eq!(after(&cut), Path::Cut);
        assert_eq!(after(&[Tried::Silent; 3]), Path::Cut);
        let back = [Tried::Silent, Tried::Silent, Tried::Answered];
        assert_eq!(after(&back), Path::Open);
    }

    #[test]
    fn a_service_is_where_its_url_says() {
        let service = |host: &str, port| {
            let host = host.to_owned();
            Some(Service { host, port })
        };
        let discord = service("gateway.discord.gg", 443);
        assert_eq!(Service::at("wss://gateway.discord.gg"), discord);
        assert_eq!(Service::at("http://[::1]:80/api"), service("::1", 80));
        assert_eq!(Service::at("not a url"), None);
    }

    async fn becomes(path: &mut watch::Receiver<Path>, wanted: Path) {
        let _now = path.wait_for(|now| *now == wanted).await.expect("told");
    }

    #[tokio::test]
    async fn the_path_is_cut_while_one_service_does_not_answer() {
        const TERM: Duration = Duration::from_millis(60);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let up = Service::at(&format!("ws://{address}")).expect("service");
        let services = [up.clone(), up];
        let (told, mut path) = watch::channel(Path::Doubtful);
        let script = async {
            becomes(&mut path, Path::Open).await;
            drop(listener);
            becomes(&mut path, Path::Cut).await;
            let _again = tokio::net::TcpListener::bind(address).await.expect("bind");
            becomes(&mut path, Path::Open).await;
        };
        tokio::select! {
            never = watch(&services, TERM, &told) => match never {},
            done = timeout(Duration::from_secs(10), script) => done.expect("in time"),
        }
    }
}

//! The program's own HTTP server, by which it takes jobs.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use lenticel_core::{Job, RecordedResponse};
use lenticel_http::{JobReply, JobRequest, Unanswered};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until};

use crate::death::{Deadline, Death};

/// How often a program that starts is tried.
const RETRY: Duration = Duration::from_millis(25);
/// How long the Plot is left alone after it had no job.
const PAUSE: Duration = Duration::from_millis(100);
/// Where a server that is meant for this machine alone may listen.
const LOOPBACK: [IpAddr; 2] = [
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    IpAddr::V6(Ipv6Addr::LOCALHOST),
];

/// Whether the program has a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hands {
    Free,
    Full,
}

/// What happened at a [`Front`].
#[derive(Debug)]
pub(crate) enum Knock {
    /// [`Front::is_looking`] may be true now.
    Changed,
    /// The program replied to the job of its turn.
    Replied(JobReply),
}

/// The server of one program.
#[derive(Debug)]
pub(crate) struct Front {
    port: u16,
    /// Where it listens, once it does.
    address: Option<SocketAddr>,
    /// By when it has to.
    deadline: Deadline,
    /// When the Plot is asked for a job again.
    look_at: Instant,
    /// Longest reply, in bytes.
    largest: usize,
    handed: JoinSet<Result<JobReply, Unanswered>>,
}

impl Front {
    /// Finds a port for a program. It is this program's once the listener is dropped.
    pub(crate) async fn reserve(largest: usize) -> io::Result<(Self, TcpListener)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let front = Self {
            port: listener.local_addr()?.port(),
            address: None,
            deadline: Deadline::start(),
            look_at: Instant::now(),
            largest,
            handed: JoinSet::new(),
        };
        Ok((front, listener))
    }

    /// The port where the program has to listen.
    pub(crate) const fn port(&self) -> u16 {
        self.port
    }

    /// Whether the program could take a job, and it is time to ask the Plot for one.
    pub(crate) fn is_looking(&self) -> bool {
        self.address.is_some() && self.look_at <= Instant::now()
    }

    /// The Plot has no job.
    pub(crate) fn found_none(&mut self) {
        let now = Instant::now();
        self.look_at = now.checked_add(PAUSE).unwrap_or(now);
    }

    /// Hands `job` to the program.
    ///
    /// A payload that is no request cannot become one, so that is the reply at once.
    pub(crate) fn hand(&mut self, job: Job) {
        let (Some(address), largest) = (self.address, self.largest) else {
            return;
        };
        let _handed = self.handed.spawn(async move {
            match JobRequest::decode(job.payload()) {
                Ok(request) => request.hand_to(address, largest).await,
                Err(error) => Ok(JobReply::new(RecordedResponse::new(
                    400,
                    Vec::new(),
                    error.to_string().into_bytes(),
                ))),
            }
        });
    }

    /// Waits for what happens next. Can be cancelled.
    pub(crate) async fn next(&mut self, hands: Hands) -> Result<Knock, Death> {
        if self.address.is_none() {
            self.address = Some(self.find().await?);
            return Ok(Knock::Changed);
        }
        if let Some(reply) = self.handed.join_next().await {
            let reply = reply.map_err(|error| Death::restart(&error.to_string()))?;
            let reply = reply.map_err(|error| Death::restart(&error.to_string()))?;
            return Ok(Knock::Replied(reply));
        }
        if hands == Hands::Full {
            return std::future::pending().await;
        }
        sleep_until(self.look_at).await;
        Ok(Knock::Changed)
    }

    /// Waits until the program listens.
    async fn find(&self) -> Result<SocketAddr, Death> {
        tokio::select! {
            address = listener(self.port) => Ok(address),
            () = self.deadline.passed() => {
                let reason = "the program did not listen for jobs on its PORT in time";
                Err(Death::restart(reason))
            }
        }
    }
}

/// Waits until something on this machine takes connections at `port`.
async fn listener(port: u16) -> SocketAddr {
    loop {
        if let Some(address) = listening(port).await {
            return address;
        }
        sleep(RETRY).await;
    }
}

/// Where on this machine something takes connections at `port`.
async fn listening(port: u16) -> Option<SocketAddr> {
    for ip in LOOPBACK {
        let address = SocketAddr::new(ip, port);
        if TcpStream::connect(address).await.is_ok() {
            return Some(address);
        }
    }
    None
}

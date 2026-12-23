//! Runs an [`EffectPort`] between a small HTTP client and a scripted service.

#![cfg(test)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use lenticel_core::{
    AmbiguousPolicy, InputPos, MemoryPlot, OpenedTurn, PlotStore as _, RecordedResponse,
    TurnTrigger,
};
use lenticel_http::{Destination, EffectPort, TurnEffects};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(30);

/// Answers every request with its running number and keeps what it received.
struct Service {
    url: String,
    received: Arc<Mutex<Vec<String>>>,
}

impl Service {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url = format!("http://{}", listener.local_addr().expect("address"));
        let received = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&received);
        drop(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(tokio::spawn(answer(stream, Arc::clone(&log))));
            }
        }));
        Self { url, received }
    }

    fn received(&self) -> Vec<String> {
        self.received.lock().expect("lock").clone()
    }
}

async fn answer(mut stream: TcpStream, log: Arc<Mutex<Vec<String>>>) {
    let request = read_message(&mut stream).await;
    let count = {
        let mut log = log.lock().expect("lock");
        log.push(request);
        log.len()
    };
    let body = format!("answer {count}");
    let length = body.len();
    let head = format!(
        "HTTP/1.1 201 Created\r\nx-kept: yes\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n"
    );
    let response = head + &body;
    stream.write_all(response.as_bytes()).await.expect("answer");
}

/// Reads one HTTP message whose body length is given by `content-length`.
async fn read_message(stream: &mut TcpStream) -> String {
    let mut text = String::new();
    loop {
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .filter_map(|line| line.split_once(": "))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map_or(0, |(_, length)| length.parse().expect("length"));
            if body.len() >= length {
                return text;
            }
        }
        let mut buffer = [0; 4096];
        let read = stream.read(&mut buffer).await.expect("read");
        assert_ne!(read, 0, "cut off after {text:?}");
        text.push_str(std::str::from_utf8(&buffer[..read]).expect("text"));
    }
}

/// The port under test and the Plot it writes to.
struct Bench {
    plot: MemoryPlot,
    port: EffectPort,
    address: String,
    opened: OpenedTurn,
}

impl Bench {
    /// A new container generation with its turn opened but not begun.
    async fn start(mut plot: MemoryPlot, url: &str) -> Self {
        let generation = plot.claim().expect("claim").generation();
        let trigger = TurnTrigger::Internal(b"timer".to_vec());
        let opened = plot.open_turn(generation, InputPos::new(0), trigger);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address").to_string();
        let gateway = RecordedResponse::new(200, Vec::new(), b"local".to_vec());
        let destination = Destination::new(url)
            .expect("URL")
            .with_header("authorization", "Bot real")
            .expect("header")
            .with_answer("/gateway", gateway);
        Self {
            plot,
            port: EffectPort::new(generation, listener, destination).expect("port"),
            address,
            opened: opened.expect("open"),
        }
    }

    fn begin(&mut self) {
        let policy = AmbiguousPolicy::Halt;
        self.port
            .begin(TurnEffects::new(self.generation(), &self.opened, policy));
    }

    fn generation(&self) -> lenticel_core::Generation {
        let attempts = u64::from(self.opened.attempts());
        lenticel_core::Generation::from_raw(attempts).expect("one attempt per generation")
    }

    /// Sends a request as the container and runs the port until the answer is there.
    async fn request(&mut self, method: &str, path: &str, body: &str) -> String {
        let address = self.address.clone();
        let length = body.len();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nhost: discord\r\nauthorization: Bot placeholder\r\n\
             x-kept: yes\r\ncontent-length: {length}\r\n\r\n{body}"
        );
        let container = async {
            let mut stream = TcpStream::connect(address).await.expect("connect");
            let sent = stream.write_all(request.as_bytes()).await;
            sent.expect("send");
            read_message(&mut stream).await
        };
        tokio::pin!(container);
        loop {
            let event = tokio::select! {
                response = &mut container => return response,
                event = timeout(LIMIT, self.port.next()) => event.expect("in time"),
            };
            let handled = self.port.handle(&mut self.plot, event.expect("serving"));
            handled.expect("the turn goes on");
        }
    }
}

#[tokio::test]
async fn a_rerun_is_answered_without_the_service() {
    let service = Service::start().await;
    let mut first = Bench::start(MemoryPlot::new(), &service.url).await;
    first.begin();
    let answer = first.request("POST", "/messages?a=1", "hi").await;
    assert!(answer.starts_with("HTTP/1.1 201 Created"), "{answer}");
    assert!(answer.contains("x-kept: yes"), "{answer}");
    assert!(answer.ends_with("answer 1"), "{answer}");

    let received = service.received();
    let [request] = received.as_slice() else {
        panic!("one request: {received:?}");
    };
    assert!(request.starts_with("POST /messages?a=1 "), "{request}");
    assert!(request.contains("authorization: Bot real\r\n"), "{request}");
    assert!(!request.contains("placeholder"), "{request}");
    assert!(!request.contains("host: discord"), "{request}");
    assert!(request.contains("x-kept: yes"), "{request}");
    assert!(request.ends_with("\r\n\r\nhi"), "{request}");

    // The runner dies before the turn commits.
    let mut second = Bench::start(first.plot, &service.url).await;
    second.begin();
    let again = second.request("POST", "/messages?a=1", "hi").await;
    assert!(again.ends_with("answer 1"), "from the journal: {again}");
    let new = second.request("POST", "/messages?a=1", "other").await;
    assert!(new.ends_with("answer 2"), "a new request: {new}");
    assert_eq!(service.received().len(), 2, "nothing was repeated");
    assert_eq!(second.port.end().expect("complete").len(), 2, "consumed");
}

#[tokio::test]
async fn requests_between_turns_are_not_journaled() {
    let service = Service::start().await;
    let mut bench = Bench::start(MemoryPlot::new(), &service.url).await;
    let answer = bench.request("GET", "/me", "").await;
    assert!(answer.ends_with("answer 1"), "{answer}");
    assert!(bench.port.end().expect("no turn").is_empty(), "no effects");
    let local = bench.request("GET", "/gateway", "").await;
    assert!(local.ends_with("local"), "{local}");
    assert_eq!(service.received().len(), 1, "the fixed answer stays here");
}

#[tokio::test]
async fn a_failed_exchange_is_replayed_too() {
    let mut first = Bench::start(MemoryPlot::new(), "http://127.0.0.1:1").await;
    first.begin();
    let refused = first.request("POST", "/messages", "hi").await;
    assert!(refused.starts_with("HTTP/1.1 502 "), "{refused}");

    let service = Service::start().await;
    let mut second = Bench::start(first.plot, &service.url).await;
    second.begin();
    let again = second.request("POST", "/messages", "hi").await;
    assert!(again.starts_with("HTTP/1.1 502 "), "{again}");
    assert_eq!(
        service.received().len(),
        0,
        "the container takes the same path"
    );
}

#[test]
fn a_destination_needs_a_host_and_hides_its_headers() {
    assert!(Destination::new("/messages").is_err(), "no host");
    let destination = Destination::new("https://example.com/")
        .expect("URL")
        .with_header("authorization", "Bot secret")
        .expect("header");
    assert!(!format!("{destination:?}").contains("secret"), "hidden");
}

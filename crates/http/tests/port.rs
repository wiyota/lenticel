//! Runs an [`EffectPort`] between a small HTTP client and a scripted service.

#![cfg(test)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use hyper::Request;
use hyper::body::Bytes;
use lenticel_core::{
    AmbiguousPolicy, InputPos, MemoryPlot, OpenedTurn, PlotStore as _, RecordedOutcome,
    RecordedResponse, TurnTrigger,
};
use lenticel_http::{
    Destination, Destinations, DoneBefore, EffectPort, NonceField, RequestNumber, Serving,
    TurnEffects,
};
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
    let is_reaction = request.starts_with("POST /reactions ");
    let count = {
        let mut log = log.lock().expect("lock");
        log.push(request);
        log.len()
    };
    let body = if is_reaction {
        r#"{"error":"already"}"#.to_owned()
    } else {
        format!("answer {count}")
    };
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

/// A service in the runner's process. It keeps the requests it got with their numbers.
#[derive(Default)]
struct Here {
    served: Mutex<Vec<(String, Option<RequestNumber>)>>,
}

impl Here {
    fn served(&self) -> Vec<(String, Option<RequestNumber>)> {
        self.served.lock().expect("lock").clone()
    }
}

impl lenticel_http::Service for Here {
    fn serve(&self, request: Request<Bytes>, number: Option<RequestNumber>) -> Serving {
        let text = format!(
            "{} {} {}",
            request.method(),
            request.uri(),
            String::from_utf8_lossy(request.body())
        );
        self.served.lock().expect("lock").push((text, number));
        let body = match request.uri().path() {
            "/never" => return Box::pin(std::future::pending()),
            "/large" => vec![b'a'; 8 * 1024 * 1024 + 1],
            _ => b"from here".to_vec(),
        };
        let response = RecordedResponse::new(200, Vec::new(), body);
        Box::pin(std::future::ready(RecordedOutcome::Response(response)))
    }
}

/// The port under test and the Plot it writes to.
struct Bench {
    plot: MemoryPlot,
    here: Arc<Here>,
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
            .with_answer("/gateway", gateway)
            .with_nonce(NonceField::new("/messages", "nonce").switched_on_by("enforce"))
            .with_done_before(
                DoneBefore::new("/reactions", "error", "already"),
                RecordedResponse::new(200, Vec::new(), b"added".to_vec()),
            );
        let with_token = Destination::new(url)
            .expect("URL")
            .with_secret_in_path("bot", "1:real")
            .expect("token")
            .with_polls("/getEvents");
        let here = Arc::new(Here::default());
        let service: Arc<dyn lenticel_http::Service> = Arc::<Here>::clone(&here);
        let destinations = Destinations::new()
            .with("shop.internal", Destination::here(service))
            .with("discord", destination)
            .with("telegram", with_token);
        Self {
            plot,
            here,
            port: EffectPort::new(generation, listener, destinations).expect("port"),
            address,
            opened: opened.expect("open"),
        }
    }

    fn begin(&mut self) {
        self.begin_with(AmbiguousPolicy::Halt);
    }

    fn begin_with(&mut self, policy: AmbiguousPolicy) {
        let effects = TurnEffects::new(self.generation(), &self.opened, policy);
        self.port.begin(effects.for_event(b"event 1"));
    }

    fn generation(&self) -> lenticel_core::Generation {
        let attempts = u64::from(self.opened.attempts());
        lenticel_core::Generation::from_raw(attempts).expect("one attempt per generation")
    }

    /// Sends a request as the container and runs the port until the answer is there.
    async fn request(&mut self, method: &str, path: &str, body: &str) -> String {
        self.typed_request(method, path, "text/plain", body).await
    }

    async fn post(&mut self, (kind, body): &(String, String)) -> String {
        self.typed_request("POST", "/messages", kind, body).await
    }

    async fn request_to(&mut self, host: &str, method: &str, path: &str) -> String {
        let request = format!("{method} {path} HTTP/1.1\r\nhost: {host}\r\n\r\n");
        self.exchange(&request).await
    }

    async fn typed_request(&mut self, method: &str, path: &str, kind: &str, body: &str) -> String {
        let length = body.len();
        let request = format!(
            "{method} {path} HTTP/1.1\r\nhost: discord\r\nauthorization: Bot placeholder\r\n\
             x-kept: yes\r\ncontent-type: {kind}\r\ncontent-length: {length}\r\n\r\n{body}"
        );
        self.exchange(&request).await
    }

    async fn exchange(&mut self, request: &str) -> String {
        let address = self.address.clone();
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
            if let Some(poll) = handled.expect("the turn goes on") {
                let limit = poll.parameter("limit").unwrap_or_default();
                let events = format!("{limit} events").into_bytes();
                let answered = poll.answer(RecordedResponse::new(200, Vec::new(), events));
                answered.expect("still waiting");
            }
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
async fn a_host_without_a_destination_is_refused() {
    let service = Service::start().await;
    let mut bench = Bench::start(MemoryPlot::new(), &service.url).await;
    bench.begin();
    let refusal = bench.request_to("other", "GET", "/me").await;
    assert!(refusal.starts_with("HTTP/1.1 421 "), "{refusal}");
    let answer = bench.request_to("Discord:443", "GET", "/me").await;
    assert!(answer.ends_with("answer 1"), "{answer}");
    assert_eq!(service.received().len(), 1, "only the known host");
    assert_eq!(bench.port.end().expect("complete").len(), 1, "one effect");
}

#[tokio::test]
async fn a_service_in_this_process_knows_a_request_that_is_sent_again() {
    let nowhere = "http://127.0.0.1:1";
    let mut first = Bench::start(MemoryPlot::new(), nowhere).await;
    first.begin();
    for _ in 0..2 {
        let answer = first.request_to("shop.internal", "POST", "/add?n=1").await;
        assert!(answer.ends_with("from here"), "{answer}");
    }
    let cut_off = first.request_to("shop.internal", "POST", "/never");
    let waited = timeout(Duration::from_millis(200), cut_off).await;
    assert!(waited.is_err(), "the runner dies before the reply");
    let served = first.here.served();
    let [(add, one), (_, two), (_, never)] = served.as_slice() else {
        panic!("three requests: {served:?}");
    };
    assert_eq!(add, "POST http://shop.internal/add?n=1 ", "as it was sent");
    let turns = served
        .iter()
        .map(|(_, number)| number.map(RequestNumber::turn));
    assert!(turns.eq([Some(first.opened.number()); 3]), "{served:?}");
    assert!(one != two && two != never && one != never, "{served:?}");

    let never = *never;
    let mut second = Bench::start(first.plot, nowhere).await;
    second.begin_with(AmbiguousPolicy::RetrySend);
    for _ in 0..2 {
        let _journaled = second.request_to("shop.internal", "POST", "/add?n=1").await;
    }
    let again = second.request_to("shop.internal", "POST", "/never");
    let unanswered = timeout(Duration::from_millis(200), again).await;
    assert!(unanswered.is_err(), "still no reply");
    let resent = second.here.served();
    let numbers = resent.iter().map(|(_, number)| *number);
    assert!(numbers.eq([never]), "only that one, as before: {resent:?}");
}

#[tokio::test]
async fn a_service_in_this_process_gets_no_number_outside_of_turns() {
    let mut bench = Bench::start(MemoryPlot::new(), "http://127.0.0.1:1").await;
    let answer = bench.request_to("shop.internal", "GET", "/list").await;
    assert!(answer.ends_with("from here"), "{answer}");
    let served = bench.here.served();
    assert!(matches!(served.as_slice(), [(_, None)]), "{served:?}");
    let large = bench.request_to("shop.internal", "GET", "/large").await;
    assert!(large.starts_with("HTTP/1.1 502 "), "over the limit");
}

#[tokio::test]
async fn a_token_in_the_path_is_replaced() {
    let service = Service::start().await;
    let mut bench = Bench::start(MemoryPlot::new(), &service.url).await;
    for path in ["/bot1:x/send?bot=x", "/file/bot1:x/bot.txt", "/other"] {
        let _answer = bench.request_to("telegram", "GET", path).await;
    }
    let received = service.received();
    let paths = received.iter().map(|request| request.split(' ').nth(1));
    let wanted = ["/bot1:real/send?bot=x", "/file/bot1:real/bot.txt", "/other"];
    assert!(paths.eq(wanted.map(Some)), "{received:?}");
}

#[tokio::test]
async fn a_request_for_events_is_left_to_the_runner() {
    let service = Service::start().await;
    let mut bench = Bench::start(MemoryPlot::new(), &service.url).await;
    bench.begin();
    let answer = bench
        .request_to("telegram", "GET", "/bot1:x/getevents?limit=3")
        .await;
    assert!(answer.ends_with("3 events"), "{answer}");
    assert!(service.received().is_empty(), "nothing is sent on");
    assert!(bench.port.end().expect("complete").is_empty(), "no effects");
}

#[tokio::test]
async fn background_work_during_a_turn_is_not_journaled() {
    let service = Service::start().await;
    let mut bench = Bench::start(MemoryPlot::new(), &service.url).await;
    bench.begin();
    let kind = "text/plain\r\nlenticel-turn: none";
    let answer = bench.typed_request("PUT", "/commands", kind, "[]").await;
    assert!(answer.ends_with("answer 1"), "{answer}");
    let received = service.received();
    assert!(!received.concat().contains("lenticel"), "{received:?}");
    assert!(bench.port.end().expect("complete").is_empty(), "no effects");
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

/// A message as a client library sends it, with a value that is new each time.
fn message(random: &str) -> (String, String) {
    let object = format!(r#"{{"nonce":"{random}","content":"hi"}}"#);
    ("application/json".to_owned(), object)
}

/// The same with a file.
fn message_with_file(random: &str) -> (String, String) {
    let (_, object) = message(random);
    let body = format!(
        "--{random}\r\ncontent-disposition: form-data; name=\"payload_json\"\r\n\r\n{object}\r\n\
         --{random}\r\ncontent-disposition: form-data; name=\"files[0]\"\r\n\r\nfile\r\n--{random}--\r\n"
    );
    (format!("multipart/form-data; boundary={random}"), body)
}

/// The nonce that the service got.
fn nonce(request: &str) -> &str {
    assert!(request.contains(r#""enforce":true"#), "{request}");
    let (_, rest) = request.split_once(r#""nonce":""#).expect("nonce");
    rest.split_once('"').expect("end").0
}

#[tokio::test]
async fn random_values_of_the_client_library_do_not_make_a_new_request() {
    for write in [message, message_with_file] {
        let service = Service::start().await;
        let mut first = Bench::start(MemoryPlot::new(), &service.url).await;
        first.begin();
        let _answer = first.post(&write("aaaaaa")).await;

        let mut second = Bench::start(first.plot, &service.url).await;
        second.begin();
        let again = second.post(&write("bbbbbb")).await;
        assert!(again.ends_with("answer 1"), "from the journal: {again}");
        let twice = second.post(&write("cccccc")).await;
        assert!(twice.ends_with("answer 2"), "said twice: {twice}");

        let received = service.received();
        let [one, two] = received.as_slice() else {
            panic!("two requests: {received:?}");
        };
        assert_eq!(nonce(one).len(), 24, "{one}");
        assert_ne!(nonce(one), nonce(two), "two messages");
        assert!(one.contains(r#""content":"hi""#), "{one}");
        let end = write("aaaaaa")
            .1
            .rsplit_once('}')
            .expect("object")
            .1
            .to_owned();
        assert!(one.ends_with(&end), "the rest is as it was: {one}");
    }
}

#[tokio::test]
async fn a_request_sent_again_has_the_same_nonce() {
    let service = Service::start().await;
    for _ in 0..2 {
        // Two Plots that know nothing of each other, but the same event.
        let mut bench = Bench::start(MemoryPlot::new(), &service.url).await;
        bench.begin();
        let _answer = bench.post(&message("aaaaaa")).await;
    }
    let received = service.received();
    let [one, two] = received.as_slice() else {
        panic!("two requests: {received:?}");
    };
    assert_eq!(nonce(one), nonce(two), "the service sees one message");
}

#[tokio::test]
async fn what_was_done_before_a_crash_is_no_error() {
    let service = Service::start().await;
    let mut first = Bench::start(MemoryPlot::new(), &service.url).await;
    first.begin();
    let refused = first.request("POST", "/reactions", "a").await;
    assert!(refused.ends_with(r#"{"error":"already"}"#), "{refused}");
    // The runner dies before the answer to the next one.
    let address = first.address.clone();
    let mut container = TcpStream::connect(address).await.expect("connect");
    let request = "POST /reactions HTTP/1.1\r\nhost: discord\r\ncontent-type: text/plain\r\ncontent-length: 1\r\n\r\nb";
    let sent = container.write_all(request.as_bytes()).await;
    sent.expect("send");
    let arrived = timeout(LIMIT, first.port.next()).await.expect("in time");
    let handled = first
        .port
        .handle(&mut first.plot, arrived.expect("serving"));
    assert!(handled.expect("sent").is_none(), "no poll");

    let mut second = Bench::start(first.plot, &service.url).await;
    second.begin_with(AmbiguousPolicy::RetrySend);
    let still = second.request("POST", "/reactions", "a").await;
    assert!(still.ends_with(r#"{"error":"already"}"#), "{still}");
    let added = second.request("POST", "/reactions", "b").await;
    assert!(added.ends_with("added"), "{added}");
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

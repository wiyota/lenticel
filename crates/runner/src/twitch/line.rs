//! The program's connection for events, and its subscriptions.

use std::time::Duration;

use jiff::Timestamp;
use lenticel_core::{Arrival, Offer, PlotSnapshot, ReceivedEvent, Reception, RecordedResponse};
use lenticel_http::Poll;
use lenticel_ws::twitch::{GuestListener, LoginError, Outcome, Outcomes, Subscription};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::{Interval, MissedTickBehavior, interval, sleep};

use super::ear::Owner;
use super::guests::{Guests, Said};
use super::name::id_of;
use super::{EVENTS, answer};
use crate::death::{Deadline, Death};
use crate::inbox::{Event, Room};
use crate::line::{Happening, Line, Source, Write};
use crate::place::Place;
use crate::worker::Stopped;

/// How often the program hears something. It waits 10 seconds for it.
const KEEPALIVE: Duration = Duration::from_secs(4);
/// How long a program has to subscribe to everything after it connected. Twitch itself gives it 10
/// seconds for the first one.
const SUBSCRIBING: Duration = Duration::from_secs(30);
/// How long to wait before Twitch is asked for a token again.
const PAUSE: Duration = Duration::from_secs(2);

/// The runner's side, which outlives the programs that handle the events.
#[derive(Debug)]
pub(crate) struct TwitchSource {
    ear: Owner,
    last: Place,
}

/// A subscription that the program waits for.
#[derive(Debug)]
struct Asked {
    session: String,
    subscription: Subscription,
    poll: Poll,
}

/// Whether what the program is subscribed to is all it wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// It may still subscribe to what the program before it was subscribed to.
    Subscribing,
    Settled,
}

/// One program's side of the bot.
#[derive(Debug)]
pub(crate) struct TwitchLine<'a> {
    source: &'a mut TwitchSource,
    listener: GuestListener,
    route: String,
    guests: Guests,
    phase: Phase,
    keepalives: Interval,
    /// By when the program has to have subscribed to everything.
    subscribing: Deadline,
    /// By when it has to connect.
    connecting: Deadline,
    outcomes: watch::Receiver<Outcomes>,
    asked: Vec<Asked>,
    /// What the Plot is given now.
    arriving: Option<Offer>,
}

impl TwitchSource {
    pub(super) fn new(ear: Owner) -> Self {
        Self {
            ear,
            last: Place::default(),
        }
    }
}

impl Source for TwitchSource {
    type Line<'a> = TwitchLine<'a>;

    async fn open<'a>(&'a mut self, snapshot: &'a PlotSnapshot) -> Result<TwitchLine<'a>, Death> {
        self.last = Place::of(snapshot)?;
        // The program's requests need it.
        while let Err(error) = self.ear.login().token().await {
            if matches!(error, LoginError::Refused(_)) {
                return Err(Death::Final(Stopped::Refused(error.to_string())));
            }
            tracing::warn!(%error, "waiting for Twitch");
            sleep(PAUSE).await;
        }
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut keepalives = interval(KEEPALIVE);
        keepalives.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Ok(TwitchLine {
            route: format!("{EVENTS}={}", listener.local_addr()?),
            listener: GuestListener::new(listener),
            guests: Guests::default(),
            phase: Phase::Subscribing,
            keepalives,
            subscribing: Deadline::NONE,
            connecting: Deadline::start(),
            outcomes: self.ear.outcomes(),
            source: self,
            asked: Vec::new(),
            arriving: None,
        })
    }
}

impl TwitchLine<'_> {
    /// A connection of the program began or ended, and its subscriptions with it.
    fn changed(&mut self) -> Happening {
        self.phase = Phase::Subscribing;
        (self.connecting, self.subscribing) = if self.guests.is_empty() {
            (Deadline::start(), Deadline::NONE)
        } else {
            (Deadline::NONE, Deadline::after(SUBSCRIBING))
        };
        Happening::Changed
    }

    /// The program will not subscribe to more of what the one before it was subscribed to.
    fn settle(&mut self) {
        self.phase = Phase::Settled;
        self.subscribing = Deadline::NONE;
        self.source.ear.settle_for(&self.guests.subscribed());
    }

    /// Answers the program about what Twitch has said something to.
    fn answer(&mut self) {
        let outcomes = self.outcomes.borrow_and_update().clone();
        for asked in std::mem::take(&mut self.asked) {
            let Some(outcome) = outcomes.get(&asked.subscription) else {
                self.asked.push(asked);
                continue;
            };
            let id = id_of(&asked.subscription);
            let response = match outcome {
                Outcome::Enabled(body) => {
                    let body = as_the_programs(body, &id, &asked.session);
                    self.guests.subscribe(&asked.session, asked.subscription);
                    answer(202, &body)
                }
                Outcome::Refused { status, body, .. } => answer(*status, body),
                _ => answer(503, &Value::Null),
            };
            reply(asked.poll, response);
        }
        let subscribed = self.guests.subscribed();
        if self.asked.is_empty() && !subscribed.is_empty() {
            let is_complete = self.source.ear.wanted().is_subset(&subscribed);
            if is_complete || self.phase == Phase::Settled {
                self.settle();
            }
        }
    }

    fn subscribe(&mut self, poll: Poll) {
        let asks = |name: &str| poll.parameter(name).unwrap_or_default();
        let transport: Value = serde_json::from_str(&asks("transport")).unwrap_or_default();
        let session = transport.get("session_id").and_then(Value::as_str);
        let session = session.unwrap_or_default().to_owned();
        if !self.guests.has(&session) {
            reply(poll, refusal("no such session"));
            return;
        }
        match Subscription::new(asks("type"), asks("version"), &asks("condition")) {
            Ok(subscription) => {
                tracing::debug!(kind = subscription.kind(), "the program subscribes");
                self.source.ear.want(&subscription);
                self.asked.push(Asked {
                    session,
                    subscription,
                    poll,
                });
                self.answer();
            }
            Err(error) => reply(poll, refusal(&error.to_string())),
        }
    }

    fn unsubscribe(&mut self, poll: Poll) {
        let id = poll.parameter("id").unwrap_or_default();
        self.guests.unsubscribe(|one| id_of(one) == id);
        if self.phase == Phase::Settled {
            self.settle();
        }
        reply(poll, answer(204, &Value::Null));
    }

    fn list(&self, poll: Poll) {
        let outcomes = self.outcomes.borrow().clone();
        let data: Vec<_> = self
            .guests
            .subscriptions()
            .filter_map(
                |(session, subscription)| match outcomes.get(subscription)? {
                    Outcome::Enabled(body) => {
                        let body = as_the_programs(body, &id_of(subscription), session);
                        body.pointer("/data/0").cloned()
                    }
                    Outcome::Refused { .. } | _ => None,
                },
            )
            .collect();
        let list = json!({
            "total": data.len(), "data": data, "total_cost": 0, "max_total_cost": 10,
            "pagination": {},
        });
        reply(poll, answer(200, &list));
    }
}

impl Line for TwitchLine<'_> {
    fn route(&self) -> Option<&str> {
        Some(&self.route)
    }

    async fn next(&mut self, room: Room) -> Result<Happening, Death> {
        tokio::select! {
            () = self.connecting.passed() => {
                Err(Death::restart("the program did not connect in time"))
            }
            connected = self.listener.accept(now) => {
                self.guests.add(connected?);
                Ok(self.changed())
            }
            said = self.guests.next() => Ok(match said {
                Said::Reached(turn) => Happening::Reached(turn),
                Said::Nothing => Happening::Changed,
                Said::Closed => self.changed(),
                Said::Interrupted => {
                    let _changed = self.changed();
                    Happening::Interrupted
                }
            }),
            () = self.subscribing.passed() => {
                if self.asked.is_empty() {
                    self.settle();
                } else {
                    self.subscribing = Deadline::after(SUBSCRIBING);
                }
                Ok(Happening::Changed)
            }
            changed = self.outcomes.changed() => match changed {
                Ok(()) => {
                    self.answer();
                    Ok(Happening::Changed)
                }
                // The ear says why.
                Err(_) => Err(self.source.ear.next().await.err().map_or_else(
                    || Death::restart("the connection to Twitch ended"),
                    Death::Final,
                )),
            },
            _ = self.keepalives.tick() => {
                self.guests.keep_alive(&now());
                Ok(Happening::Changed)
            }
            // Twitch sends nothing again, so what came is kept also while a turn runs.
            offer = self.source.ear.next(), if room == Room::Left => {
                let offer = offer?;
                let cursor = self.source.last.next().cursor();
                let event = ReceivedEvent::new(cursor, offer.payload().to_vec());
                let arrival = Arrival::Named(event, offer.identity());
                self.arriving = Some(offer);
                Ok(Happening::Write(Write::Arrival(arrival)))
            }
        }
    }

    fn polled(&mut self, poll: Poll) -> Happening {
        match poll.method() {
            "POST" => self.subscribe(poll),
            "DELETE" => self.unsubscribe(poll),
            _ => self.list(poll),
        }
        Happening::Changed
    }

    fn connect(&mut self) -> Result<(), Death> {
        Ok(())
    }

    fn written(&mut self, _write: Write, reception: Reception) -> Result<(), Death> {
        if reception == Reception::New {
            self.source.last = self.source.last.next();
        }
        if let Some(offer) = self.arriving.take() {
            self.source.ear.settled(&offer);
        }
        Ok(())
    }

    async fn between_turns(&mut self) -> Result<(), Death> {
        Ok(())
    }

    /// The program ignores events of a subscription that it does not have yet.
    fn is_ready(&self, event: &Event) -> bool {
        let id = subscription_id(&frame_of(event));
        let is_subscribed = || self.guests.subscriptions().any(|(_, one)| id_of(one) == id);
        !self.guests.is_empty() && (self.phase == Phase::Settled || is_subscribed())
    }

    fn deliver(&mut self, turn: u64, event: &Event) {
        let mut frame = frame_of(event);
        let id = subscription_id(&frame);
        // Libraries drop events that waited for ten minutes.
        if let Some(sent_at) = frame.pointer_mut("/metadata/message_timestamp") {
            *sent_at = now().into();
        }
        self.guests.send(turn, &frame, |one| id_of(one) == id);
    }
}

fn frame_of(event: &Event) -> Value {
    serde_json::from_str(event.text()).unwrap_or_default()
}

/// The id that the program knows the subscription of `frame` by.
fn subscription_id(frame: &Value) -> String {
    let id = frame.pointer("/payload/subscription/id");
    id.and_then(Value::as_str).unwrap_or_default().to_owned()
}

fn refusal(why: &str) -> RecordedResponse {
    let body = json!({ "error": "Bad Request", "status": 400, "message": why });
    answer(400, &body)
}

/// What Twitch answered about a subscription, as if it were the program's own.
fn as_the_programs(body: &Value, id: &str, session: &str) -> Value {
    let mut body = body.clone();
    for (at, value) in [
        ("/data/0/id", id),
        ("/data/0/transport/session_id", session),
    ] {
        if let Some(former) = body.pointer_mut(at) {
            *former = value.into();
        }
    }
    body
}

fn reply(poll: Poll, response: RecordedResponse) {
    if let Err(error) = poll.answer(response) {
        tracing::info!(%error, "a subscription");
    }
}

fn now() -> String {
    Timestamp::now().to_string()
}

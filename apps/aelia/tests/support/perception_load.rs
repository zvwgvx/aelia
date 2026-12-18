use aelia::runtime::controller::{Controller, ControllerConfig, DisabledEngine};
use aelia::runtime::perception::{PerceptionGateway, TelegramUpdates};
use aelia_domain::{
    ActorId, AllowedScope, ConversationKind, ConversationScope, IngressReceipt, MessageContent,
    MessageEvent, MessageOperation, Origin, PerceptionAudience, PerceptionConfig, Platform,
    PlatformConfig, PlatformReceipt, ReplyReference, SecretRef, SourceAccount, SourceEventIdentity,
};
use aelia_infra::platform::telegram::bot::transport::TransportError;
use aelia_infra::storage::{DispatchClaim, PlatformSender, SqliteStore};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const EVENTS: usize = 1000;
const PERIOD_MS: u64 = 10;
const START: i64 = 10_000;

#[derive(Debug)]
pub struct Sample {
    pub timings: StageTimings,
    pub offered: usize,
    pub accepted: usize,
    pub refused: usize,
    pub completed: usize,
    pub errors: u64,
    pub gaps: u64,
    pub stalled_transports: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub offered_p95_ms: f64,
    pub discord_admission_to_decision_p95_ms: f64,
    pub control_ms: f64,
    pub elapsed_s: f64,
}

#[derive(Debug)]
pub struct StageTimings {
    pub(crate) samples: usize,
    transactions: usize,
    prefix_transactions: usize,
    writer_wait_p95_ms: f64,
    sql_p95_ms: f64,
    commit_p95_ms: f64,
    coordinator_p95_ms: f64,
    discord_queue_p95_ms: f64,
    telegram_backlog_p95_ms: f64,
}

impl std::fmt::Display for StageTimings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "samples={} transactions={} prefix_transactions={} writer_wait_p95_ms={:.3} sql_p95_ms={:.3} commit_p95_ms={:.3} coordinator_p95_ms={:.3} discord_queue_p95_ms={:.3} telegram_backlog_p95_ms={:.3}",
            self.samples,
            self.transactions,
            self.prefix_transactions,
            self.writer_wait_p95_ms,
            self.sql_p95_ms,
            self.commit_p95_ms,
            self.coordinator_p95_ms,
            self.discord_queue_p95_ms,
            self.telegram_backlog_p95_ms
        )
    }
}

impl Sample {
    pub fn passes_ingress(&self) -> bool {
        self.accepted >= 990
            && self.refused <= 10
            && self.completed == self.accepted + 1
            && self.errors == 0
            && self.p95_ms <= 25.0
            && self.p99_ms <= 100.0
            && self.control_ms <= 500.0
            && self.stalled_transports == 2
    }
}

struct SyntheticPoller {
    start: Instant,
    clock: mpsc::Receiver<()>,
    decoded: Arc<std::sync::Mutex<HashMap<i64, Instant>>>,
    stall_count: Arc<AtomicUsize>,
    stalled: bool,
}

impl TelegramUpdates for SyntheticPoller {
    fn verify_polling(&mut self) -> Result<(), TransportError> {
        Ok(())
    }

    fn get_updates(&mut self, offset: Option<i64>, _: u8) -> Result<Vec<Value>, TransportError> {
        if offset.is_some_and(|offset| offset > START + 80) && !self.stalled {
            self.stalled = true;
            self.stall_count.fetch_add(1, Ordering::SeqCst);
            let _ = self.clock.recv_timeout(Duration::from_secs(5));
        }
        let last = offset.unwrap_or(START);
        let current = i64::try_from(self.start.elapsed().as_millis() / u128::from(PERIOD_MS))
            .unwrap_or(i64::MAX)
            .min(EVENTS as i64 - 1);
        let text = "x".repeat(256);
        let mut decoded = self.decoded.lock().unwrap();
        let batch = (last..=START + current).filter(|id| (id - START) % 3 == 2).take(100)
            .map(|id| {
                let chat = 200 + (id - START) / 3 % 10;
                let update = json!({"update_id":id,"message":{"message_id":id,"chat":{"id":chat,"type":"private"},"from":{"id":21},"text":text}});
                decoded.insert(id, Instant::now());
                update
            }).collect();
        Ok(batch)
    }
}

struct StalledSender(Arc<AtomicUsize>);
impl PlatformSender for StalledSender {
    fn send(&mut self, _: &DispatchClaim, text: &str) -> PlatformReceipt {
        assert_eq!(text, "Hello.");
        self.0.fetch_add(1, Ordering::SeqCst);
        thread::sleep(Duration::from_secs(5));
        PlatformReceipt::Acknowledged {
            external_id: "fixture-effect".into(),
        }
    }
}

fn wall_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

pub fn sample(path: &std::path::Path) -> Sample {
    let platforms = [
        Platform::DiscordBot,
        Platform::DiscordSelfbot,
        Platform::TelegramBot,
    ];
    let policy = PerceptionConfig {
        adapters: platforms
            .iter()
            .enumerate()
            .map(|(mode, &platform)| PlatformConfig {
                platform,
                account: "load".into(),
                enabled: true,
                secret_ref: SecretRef::Env("SYNTHETIC_LOAD_REF".into()),
                allowed_scopes: (0..10)
                    .map(|chat| AllowedScope {
                        kind: ConversationKind::Direct,
                        conversation: (200 + chat + (mode % 2) * 100).to_string(),
                        thread: None,
                        observe: true,
                        reply: mode == 0 && chat == 0,
                    })
                    .collect(),
            })
            .collect(),
    };
    let entity = aelia_domain::EntityId::new("aelia");
    let store = SqliteStore::open_with_storage(path, &entity, Default::default()).unwrap();
    let config = ControllerConfig::new(entity, 1_000).with_perception(policy);
    let controller = Controller::boot(config, store, DisabledEngine).unwrap();
    let mut gateway = PerceptionGateway::new(controller);
    let (profile, timings) = mpsc::sync_channel(EVENTS + 32);
    gateway.set_ingress_timings(profile);
    let inputs = platforms.map(|platform| {
        gateway
            .register(
                SourceAccount {
                    platform,
                    account: "load".into(),
                },
                64,
                128 * 1024,
            )
            .unwrap()
    });
    let [bot, selfbot, telegram] = inputs;
    let stalls = Arc::new(AtomicUsize::new(0));
    gateway
        .register_reply_worker(&bot, StalledSender(Arc::clone(&stalls)))
        .unwrap();
    let start = Instant::now();
    let clock_ms = wall_ms();
    let (_cancel, clock) = mpsc::channel();
    let decoded = Arc::new(std::sync::Mutex::new(HashMap::new()));
    let poll = SyntheticPoller {
        start,
        clock,
        decoded: Arc::clone(&decoded),
        stall_count: Arc::clone(&stalls),
        stalled: false,
    };
    let (complete, received) = mpsc::sync_channel(EVENTS + 32);
    let (control, worker) = gateway
        .start_with_telegram(
            vec![(telegram, poll)],
            0,
            move || clock_ms + start.elapsed().as_millis() as u64,
            move |account, result| {
                complete
                    .try_send((account.platform, result, Instant::now()))
                    .unwrap();
            },
        )
        .unwrap();
    let mut submitted = HashMap::<Platform, Vec<Instant>>::new();
    let mut refused = 0;
    let mut control_ms = 0.0;
    for index in 0..EVENTS {
        let target = start + Duration::from_millis(index as u64 * PERIOD_MS);
        if let Some(delay) = target.checked_duration_since(Instant::now()) {
            thread::sleep(delay);
        }
        if index == 300 {
            let control_start = Instant::now();
            control
                .pause()
                .unwrap()
                .recv_timeout(Duration::from_millis(500))
                .unwrap()
                .unwrap();
            control_ms = control_start.elapsed().as_secs_f64() * 1_000.0;
            control
                .resume()
                .unwrap()
                .recv_timeout(Duration::from_millis(500))
                .unwrap()
                .unwrap();
        }
        let selected = match index % 3 {
            0 => &bot,
            1 => &selfbot,
            _ => continue,
        };
        let platform = selected.account().platform;
        let chat = (200 + index / 3 % 10 + (index % 3) * 100).to_string();
        let make_event = |id: String, text: String| MessageEvent {
            source_identity: SourceEventIdentity::Stable(id.clone()),
            scope: ConversationScope::new(platform, "load", ConversationKind::Direct, &chat, None)
                .unwrap(),
            message_id: id,
            operation: MessageOperation::Create,
            actor: Some(ActorId::new("21")),
            audience: PerceptionAudience::Direct { participant: None },
            addressed_entity: None,
            mentions_own_account: None,
            mentions: None,
            reply_to: ReplyReference::None,
            occurred_at: None,
            observed_at: wall_ms(),
            content: MessageContent::Present(text),
            origin: Origin::External,
            attribution_confident: true,
        };
        if index == 0 {
            bot.queue(make_event("fixture-greeting".into(), "hello".into()))
                .unwrap();
            submitted.entry(platform).or_default().push(Instant::now());
        }
        let produced = Instant::now();
        if selected
            .queue(make_event(
                (START + index as i64).to_string(),
                "x".repeat(256),
            ))
            .is_ok()
        {
            submitted.entry(platform).or_default().push(produced);
        } else {
            refused += 1;
        }
    }
    let offer_stop = Instant::now();
    let stop = offer_stop + Duration::from_secs(3);
    let mut count = HashMap::<Platform, usize>::new();
    let mut latencies = Vec::with_capacity(EVENTS);
    let mut discord_latencies = Vec::with_capacity(EVENTS);
    let mut offered_latencies = Vec::with_capacity(EVENTS);
    let mut telegram_decoded_latencies = Vec::with_capacity(EVENTS);
    let mut completed = 0;
    let mut bad = 0;
    while completed + refused + bad < EVENTS + 1 {
        let Some(wait) = stop.checked_duration_since(Instant::now()) else {
            break;
        };
        let Ok((platform, receipt, finished)) = received.recv_timeout(wait) else {
            break;
        };
        if receipt != Ok(IngressReceipt::AcceptedTransient) {
            bad += 1;
            continue;
        }
        let place = count.entry(platform).or_default();
        if platform == Platform::TelegramBot {
            let index = 2 + 3 * *place;
            let offered = start + Duration::from_millis(index as u64 * PERIOD_MS);
            let decoded = decoded
                .lock()
                .unwrap()
                .remove(&(START + index as i64))
                .unwrap();
            let latency = finished.saturating_duration_since(decoded).as_secs_f64() * 1_000.0;
            latencies.push(latency);
            telegram_decoded_latencies.push(latency);
            offered_latencies
                .push(finished.saturating_duration_since(offered).as_secs_f64() * 1_000.0);
        } else if let Some(produced) = submitted.get(&platform).and_then(|times| times.get(*place))
        {
            if !(platform == Platform::DiscordBot && *place == 0) {
                let elapsed = finished.saturating_duration_since(*produced).as_secs_f64() * 1_000.0;
                latencies.push(elapsed);
                discord_latencies.push(elapsed);
                offered_latencies.push(elapsed);
            }
        } else {
            bad += 1;
        }
        *place += 1;
        completed += 1;
    }
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    let report = worker.join().unwrap();
    let elapsed_s = start.elapsed().as_secs_f64();
    latencies.sort_by(f64::total_cmp);
    discord_latencies.sort_by(f64::total_cmp);
    offered_latencies.sort_by(f64::total_cmp);
    let percentile = |values: &[f64], pct: usize| {
        values
            .get((values.len() * pct).div_ceil(100).saturating_sub(1))
            .copied()
            .unwrap_or(f64::INFINITY)
    };
    let stages = timings.try_iter().collect::<Vec<_>>();
    let percentile_of = |sample: fn(&aelia::runtime::perception::IngressTiming) -> Duration,
                         platform: Option<Platform>| {
        let mut values = stages
            .iter()
            .filter(|stage| platform.is_none_or(|key| stage.platform == key))
            .map(|stage| sample(stage).as_secs_f64() * 1_000.0)
            .collect::<Vec<_>>();
        values.sort_by(f64::total_cmp);
        percentile(&values, 95)
    };
    telegram_decoded_latencies.sort_by(f64::total_cmp);
    Sample {
        timings: StageTimings {
            samples: stages.iter().map(|stage| stage.prefix).sum(),
            transactions: stages.len(),
            prefix_transactions: stages.iter().filter(|stage| stage.prefix > 1).count(),
            writer_wait_p95_ms: percentile_of(|t| t.transaction.writer_wait, None),
            sql_p95_ms: percentile_of(|t| t.transaction.transaction, None),
            commit_p95_ms: percentile_of(|t| t.transaction.commit, None),
            coordinator_p95_ms: percentile_of(|t| t.coordinator, None),
            discord_queue_p95_ms: percentile_of(|t| t.queue_wait, Some(Platform::DiscordBot)),
            telegram_backlog_p95_ms: percentile(&telegram_decoded_latencies, 95),
        },
        offered: EVENTS,
        accepted: EVENTS - refused,
        refused,
        completed,
        errors: report.transport_errors + report.refused + report.reply_failures + bad as u64,
        gaps: report.telegram_gap_signals,
        stalled_transports: stalls.load(Ordering::SeqCst),
        p50_ms: percentile(&latencies, 50),
        p95_ms: percentile(&latencies, 95),
        p99_ms: percentile(&latencies, 99),
        discord_admission_to_decision_p95_ms: percentile(&discord_latencies, 95),
        offered_p95_ms: percentile(&offered_latencies, 95),
        control_ms,
        elapsed_s,
    }
}

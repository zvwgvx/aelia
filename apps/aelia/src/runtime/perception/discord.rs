use super::*;

impl PlatformIngress {
    pub fn discord(&self, authenticated_actor: &str) -> Result<DiscordIngress, IngressError> {
        let mode = match self.account.platform {
            Platform::DiscordBot => DiscordMode::Bot,
            Platform::DiscordSelfbot => DiscordMode::Selfbot,
            _ => return Err(IngressError::Invalid),
        };
        let normalizer = DiscordNormalizer::new(mode, &self.account.account, authenticated_actor)
            .map_err(|_| IngressError::Invalid)?;
        Ok(DiscordIngress {
            input: self.clone(),
            normalizer,
            protocol: DiscordProtocol::new(),
            pending: None,
            possible_gap: false,
        })
    }
}

pub struct DiscordIngress {
    input: PlatformIngress,
    normalizer: DiscordNormalizer,
    protocol: DiscordProtocol,
    pending: Option<(String, Value)>,
    possible_gap: bool,
}

impl DiscordIngress {
    pub fn receive(&mut self, frame: &Value, now_ms: u64) -> Result<ProtocolAction, IngressError> {
        let action = self
            .protocol
            .receive(frame, now_ms)
            .map_err(|_| IngressError::Invalid)?;
        if matches!(action, ProtocolAction::Reconnect) {
            self.pending = None;
            if frame.get("op").and_then(Value::as_u64) == Some(9)
                && frame.get("d").and_then(Value::as_bool) == Some(false)
            {
                self.possible_gap = true;
            }
        }
        if let ProtocolAction::Dispatch { name, data, .. } = &action {
            if matches!(
                name.as_str(),
                "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE"
            ) {
                self.pending = Some((name.clone(), data.clone()));
            } else {
                self.protocol
                    .accept_dispatch()
                    .map_err(|_| IngressError::Invalid)?;
            }
        }
        Ok(action)
    }

    pub fn admit(
        &mut self,
        channel: DiscordChannel,
        observed_at_ms: u64,
    ) -> Result<DiscordAdmission, IngressError> {
        if !self.input.open.load(Ordering::Acquire) {
            return Ok(DiscordAdmission::Retry);
        }
        let (name, data) = self.pending.as_ref().ok_or(IngressError::Invalid)?;
        let policy = PerceptionPolicy::new(&self.input.policy);
        let disposition = enqueue_discord_dispatch(
            &policy,
            &self.normalizer,
            name,
            data,
            channel,
            observed_at_ms,
            &self.input.sender,
        )
        .map_err(|_| IngressError::Invalid)?;
        if matches!(
            disposition,
            DiscordAdmission::Queued | DiscordAdmission::Ignored
        ) {
            self.protocol
                .accept_dispatch()
                .map_err(|_| IngressError::Invalid)?;
            self.pending = None;
        }
        Ok(disposition)
    }

    pub fn heartbeat_due(&mut self, now_ms: u64) -> Result<Option<ProtocolAction>, IngressError> {
        let action = self
            .protocol
            .heartbeat_due(now_ms)
            .map_err(|_| IngressError::Invalid)?;
        if matches!(action, Some(ProtocolAction::Reconnect)) {
            self.disconnected();
        }
        Ok(action)
    }

    pub fn disconnected(&mut self) {
        self.protocol.disconnected();
        self.pending = None;
    }

    pub fn possible_gap(&self) -> bool {
        self.possible_gap
    }
}

pub(super) struct DiscordBotWorker {
    stop: Arc<AtomicBool>,
    gaps: Arc<std::sync::atomic::AtomicU64>,
    thread: Option<JoinHandle<()>>,
}

impl DiscordBotWorker {
    pub(super) fn start(
        input: PlatformIngress,
        normalizer: DiscordNormalizer,
        token: String,
        intents: u64,
        connect: impl Fn() -> Result<DiscordTransport, DiscordTransportError> + Send + 'static,
        resolve: impl Fn(&str) -> Option<DiscordChannel> + Send + 'static,
    ) -> Result<Self, IngressError> {
        let stop = Arc::new(AtomicBool::new(false));
        let gaps = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let exit = Arc::clone(&stop);
        let gap_count = Arc::clone(&gaps);
        let thread = thread::Builder::new()
            .name("aelia-discord-bot".into())
            .spawn(move || {
                let start = Instant::now();
                let base = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|time| time.as_millis() as u64)
                    .unwrap_or(0);
                let clock = || base.saturating_add(start.elapsed().as_millis() as u64);
                let Ok(transport) = connect() else {
                    gap_count.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                let Ok(mut runtime) = DiscordRuntime::new(transport, &token, intents) else {
                    gap_count.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                let mut pending: Option<(String, Value, DiscordChannel, u64)> = None;
                let policy = PerceptionPolicy::new(&input.policy);
                while !exit.load(Ordering::Acquire) {
                    let action = if let Some((name, data, channel, observed)) = pending.as_ref() {
                        let receipt = if input.open.load(Ordering::Acquire) {
                            enqueue_discord_dispatch(
                                &policy,
                                &normalizer,
                                name,
                                data,
                                channel.clone(),
                                *observed,
                                &input.sender,
                            )
                            .unwrap_or(DiscordAdmission::Disconnected)
                        } else {
                            DiscordAdmission::Retry
                        };
                        match receipt {
                            DiscordAdmission::Queued | DiscordAdmission::Ignored => {
                                if runtime.accept_dispatch().is_err() {
                                    break;
                                }
                                pending = None;
                                continue;
                            }
                            DiscordAdmission::Retry => runtime.poll_while_pending(clock()),
                            DiscordAdmission::Disconnected => break,
                        }
                    } else {
                        runtime.step(clock())
                    };
                    match action {
                        Ok(DiscordRuntimeAction::Progress) => {}
                        Ok(DiscordRuntimeAction::Dispatch { name, data }) => {
                            if let Some(channel) =
                                discord_worker_channel(&input, &name, &data, &resolve)
                            {
                                pending = Some((name, data, channel, clock()));
                            } else if runtime.accept_dispatch().is_err() {
                                break;
                            }
                        }
                        Ok(DiscordRuntimeAction::Reconnect) | Err(_) => {
                            pending = None;
                            gap_count.fetch_add(1, Ordering::Relaxed);
                            let mut reconnected = false;
                            for attempt in 0..4u64 {
                                let until =
                                    Instant::now() + Duration::from_millis(250u64 << attempt);
                                while Instant::now() < until && !exit.load(Ordering::Acquire) {
                                    thread::sleep(Duration::from_millis(16));
                                }
                                if exit.load(Ordering::Acquire) {
                                    break;
                                }
                                if let Ok(transport) = connect()
                                    && runtime.replace_transport(transport).is_ok()
                                {
                                    reconnected = true;
                                    break;
                                }
                            }
                            if !reconnected {
                                break;
                            }
                        }
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        Ok(Self {
            stop,
            gaps,
            thread: Some(thread),
        })
    }

    pub(super) fn shutdown(&mut self) -> u64 {
        self.stop.store(true, Ordering::Release);
        if self.thread.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(thread) = self.thread.take()
        {
            let _ = thread.join();
        }
        self.gaps.load(Ordering::Relaxed)
    }
}

impl Drop for DiscordBotWorker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn discord_worker_channel(
    input: &PlatformIngress,
    name: &str,
    data: &Value,
    resolve: &impl Fn(&str) -> Option<DiscordChannel>,
) -> Option<DiscordChannel> {
    if !matches!(name, "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE") {
        return None;
    }
    let channel = data.get("channel_id")?.as_str()?;
    let adapter = input.policy.adapters.iter().find(|adapter| {
        adapter.platform == input.account.platform && adapter.account == input.account.account
    })?;
    let rule = adapter.allowed_scopes.iter().find(|rule| {
        rule.observe && rule.thread.as_deref().unwrap_or(&rule.conversation) == channel
    })?;
    let guild = data.get("guild_id").and_then(Value::as_str);
    if rule.kind == aelia_domain::ConversationKind::Direct
        && guild.is_none()
        && rule.thread.is_none()
    {
        return Some(DiscordChannel::DirectMessage {
            channel_id: channel.into(),
        });
    }
    resolve(channel)
}

impl<E: EnginePort> PerceptionGateway<E> {
    pub fn register_discord_bot_loopback(
        &mut self,
        input: &PlatformIngress,
        endpoint: &str,
        authenticated_actor: &str,
        token: &str,
    ) -> Result<(), IngressError> {
        let endpoint = endpoint.to_owned();
        self.register_discord_bot_worker(input, authenticated_actor, token, 0, move || {
            DiscordTransport::connect_loopback(&endpoint)
        })
    }

    fn register_discord_bot_worker(
        &mut self,
        input: &PlatformIngress,
        authenticated_actor: &str,
        token: &str,
        intents: u64,
        connect: impl Fn() -> Result<DiscordTransport, DiscordTransportError> + Send + 'static,
    ) -> Result<(), IngressError> {
        if input.account.platform != Platform::DiscordBot
            || !Arc::ptr_eq(&input.open, &self.admission_open)
            || self
                .discord_bots
                .iter()
                .any(|(account, _)| account == &input.account)
        {
            return Err(IngressError::Invalid);
        }
        let normalizer = DiscordNormalizer::new(
            DiscordMode::Bot,
            &input.account.account,
            authenticated_actor,
        )
        .map_err(|_| IngressError::Invalid)?;
        let worker = DiscordBotWorker::start(
            input.clone(),
            normalizer,
            token.to_owned(),
            intents,
            connect,
            |_| None,
        )?;
        self.discord_bots.push((input.account.clone(), worker));
        Ok(())
    }
}

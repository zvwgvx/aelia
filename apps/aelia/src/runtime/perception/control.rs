use super::*;

#[derive(Clone)]
pub struct GatewayControl(
    SyncSender<Control>,
    SyncSender<LocalWork>,
    SyncSender<SyncSender<RuntimeStatus>>,
);
pub struct GatewayControlReceiver(
    pub(super) Receiver<Control>,
    pub(super) Receiver<LocalWork>,
    pub(super) Receiver<SyncSender<RuntimeStatus>>,
);

pub(super) type LocalResult = Result<IngestOutcome, ControllerError>;

pub(super) fn record_local(
    report: &mut ExitReport,
    reply: SyncSender<LocalResult>,
    result: LocalResult,
) {
    if result.is_ok() {
        report.local_completed = report.local_completed.saturating_add(1);
    } else {
        report.local_refused = report.local_refused.saturating_add(1);
    }
    let _ = reply.send(result);
}

pub struct TerminalSession {
    pub terminal: LocalTerminal,
    pub updates: Receiver<LocalResult>,
    connected: watch::Sender<bool>,
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        self.connected.send_replace(false);
    }
}

#[derive(Default)]
pub(super) struct LocalTerminals {
    next: u64,
    entries: Vec<(
        LocalTerminal,
        watch::Receiver<bool>,
        SyncSender<LocalResult>,
    )>,
}

impl LocalTerminals {
    pub(super) fn connection(
        &self,
        terminal: Option<LocalTerminal>,
    ) -> Option<watch::Receiver<bool>> {
        let terminal = terminal?;
        self.entries
            .iter()
            .find(|(id, _, _)| *id == terminal)
            .map(|(_, connected, _)| connected.clone())
    }

    pub(super) fn reap(&mut self, controller: &mut Controller<impl EnginePort>) {
        self.entries.retain(|(id, connected, _)| {
            let connected = *connected.borrow();
            if !connected {
                controller.disconnect_terminal(*id);
            }
            connected
        });
    }

    fn attach(
        &mut self,
        controller: &Controller<impl EnginePort>,
    ) -> Result<TerminalSession, ControllerError> {
        if self.entries.len() >= MAX_LOCAL_TERMINALS {
            return Err(ControllerError::Paused);
        }
        let sequence = controller.store().head()?.sequence;
        self.next = self
            .next
            .max(sequence)
            .checked_add(1)
            .ok_or(aelia_domain::CommitError::Unavailable)?;
        let terminal = LocalTerminal(self.next);
        let (connected, connection) = watch::channel(true);
        let (sender, updates) = mpsc::sync_channel(8);
        self.entries.push((terminal, connection, sender));
        Ok(TerminalSession {
            terminal,
            updates,
            connected,
        })
    }

    pub(super) fn complete(
        &self,
        controller: &mut Controller<impl EnginePort>,
        report: &mut ExitReport,
        (reply, terminal): (Option<SyncSender<LocalResult>>, Option<LocalTerminal>),
        result: LocalResult,
        now: u64,
    ) {
        let sender = if let Some(reply) = reply.as_ref() {
            if result.is_ok() {
                report.local_completed = report.local_completed.saturating_add(1);
            } else {
                report.local_refused = report.local_refused.saturating_add(1);
            }
            Some(reply)
        } else {
            self.entries
                .iter()
                .find(|(id, connected, _)| Some(*id) == terminal && *connected.borrow())
                .map(|(_, _, sender)| sender)
        };
        let unsent = match sender {
            Some(sender) => match sender.try_send(result) {
                Ok(()) => return,
                Err(TrySendError::Full(result) | TrySendError::Disconnected(result)) => result,
            },
            None => result,
        };
        if let (Some(terminal), Ok(outcome)) = (terminal, unsent)
            && let Some(intent) = outcome.presentation
        {
            report.local_updates_unrendered = report.local_updates_unrendered.saturating_add(1);
            report.local_presentation_errors += u64::from(
                controller
                    .abandon_local_presentation(intent.delivery_id, terminal, now)
                    .is_err(),
            );
        }
    }
}

pub(super) struct LocalIngressWork {
    pub(super) submission: LocalSubmission,
    pub(super) chat_session: Option<u64>,
    pub(super) terminal: Option<LocalTerminal>,
    pub(super) disclosure: Option<DecisionTurnMetadata>,
    pub(super) reply: SyncSender<LocalResult>,
}

type ClaimReply = SyncSender<Result<LocalDispatchClaim, ControllerError>>;
type RenderReply = SyncSender<Result<Option<LocalPresentationReceipt>, ControllerError>>;

pub(super) enum LocalWork {
    AttachTerminal(SyncSender<Result<TerminalSession, ControllerError>>),
    AbandonPresentation(DeliveryId, LocalTerminal),
    Ingress(LocalIngressWork),
    GoalReview(String, SyncSender<Result<(), ControllerError>>),
    ClaimPresentation(DeliveryId, LocalTerminal, String, ClaimReply),
    Rendered(LocalRenderCompletion, Option<u64>, RenderReply),
}

impl LocalWork {
    pub(super) fn admit<E: EnginePort>(
        self,
        controller: &mut Controller<E>,
        terminals: &mut LocalTerminals,
        now: u64,
        may_claim: bool,
        report: &mut ExitReport,
    ) -> Option<LocalIngressWork> {
        match self {
            Self::AttachTerminal(reply) => {
                let result = if may_claim {
                    terminals.attach(controller)
                } else {
                    Err(ControllerError::Paused)
                };
                let _ = reply.send(result);
                None
            }
            Self::AbandonPresentation(id, terminal) => {
                report.local_presentation_errors += u64::from(
                    controller
                        .abandon_local_presentation(id, terminal, now)
                        .is_err(),
                );
                None
            }
            Self::Ingress(work) if may_claim => Some(work),
            Self::Ingress(work) => {
                record_local(report, work.reply, Err(ControllerError::Paused));
                None
            }
            Self::GoalReview(goal, reply) => {
                let result = if may_claim {
                    controller.propose_local_goal_review(&goal, now)
                } else {
                    Err(ControllerError::Paused)
                };
                let _ = reply.send(result);
                None
            }
            Self::ClaimPresentation(id, terminal, text, reply) => {
                let result = if may_claim {
                    controller.claim_local_presentation(id, terminal, text, now)
                } else {
                    Err(ControllerError::Paused)
                };
                if matches!(
                    result,
                    Err(ControllerError::Paused
                        | ControllerError::Store(_)
                        | ControllerError::Task(_))
                ) {
                    report.local_presentation_errors += u64::from(
                        controller
                            .abandon_local_presentation(id, terminal, now)
                            .is_err(),
                    );
                }
                let _ = reply.send(result);
                None
            }
            Self::Rendered(completion, session, reply) => {
                let result = controller.record_local_render(completion, session, now);
                report.local_presentation_errors += u64::from(!matches!(result, Ok(Some(_))));
                let _ = reply.send(result);
                None
            }
        }
    }
}

pub(super) enum Control {
    Pause(SyncSender<Result<(), IngressError>>),
    CancelTask(
        aelia_domain::TaskId,
        SyncSender<Result<aelia_domain::TaskState, ControllerError>>,
    ),
    Resume(SyncSender<Result<(), IngressError>>),
    Revoke(ConversationScope, SyncSender<Result<usize, DeliveryError>>),
    Drain(Instant),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExitReport {
    pub completed: u64,
    pub refused: u64,
    pub local_completed: u64,
    pub local_refused: u64,
    pub local_updates_unrendered: u64,
    pub local_presentation_errors: u64,
    pub discarded_unacknowledged: usize,
    pub inflight_replies: usize,
    pub reply_failures: u64,
    pub transport_errors: u64,
    pub telegram_gap_signals: u64,
    pub telegram_polls_inflight: usize,
    pub discord_gap_signals: u64,
    pub memory_settled: u64,
    pub memory_errors: u64,
    pub memory_inflight: bool,
    pub engine_inflight: bool,
}

impl GatewayControl {
    pub fn channel() -> (Self, GatewayControlReceiver) {
        let (sender, receiver) = mpsc::sync_channel(1);
        let (ordinary, local) = mpsc::sync_channel(8);
        let (diagnostics, status) = mpsc::sync_channel(1);
        (
            Self(sender, ordinary, diagnostics),
            GatewayControlReceiver(receiver, local, status),
        )
    }

    pub fn status(&self) -> Result<Receiver<RuntimeStatus>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.2.try_send(reply).map_err(|error| match error {
            TrySendError::Full(_) => IngressError::Retryable,
            TrySendError::Disconnected(_) => IngressError::Unavailable,
        })?;
        Ok(receiver)
    }

    pub fn submit_local(
        &self,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_local_in_session(submission, None, None, None)
    }

    pub fn submit_chat(
        &self,
        session: u64,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_local_in_session(submission, Some(session), None, None)
    }

    pub fn submit_terminal(
        &self,
        terminal: LocalTerminal,
        chat: bool,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_local_in_session(submission, chat.then_some(terminal.0), Some(terminal), None)
    }

    pub fn submit_nonconfidential_terminal(
        &self,
        terminal: LocalTerminal,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_nonconfidential_turn(terminal, submission, LocalTopology::default(), None)
    }

    pub fn submit_nonconfidential_turn(
        &self,
        terminal: LocalTerminal,
        submission: LocalSubmission,
        topology: LocalTopology,
        line: Option<u64>,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_attributed_turn(terminal, submission, topology, line, true)
    }

    pub(crate) fn submit_attributed_turn(
        &self,
        terminal: LocalTerminal,
        submission: LocalSubmission,
        topology: LocalTopology,
        line: Option<u64>,
        nonconfidential: bool,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        if !topology.is_valid()
            || topology
                .reply_to
                .is_some_and(|prior| prior == 0 || line.is_none_or(|line| prior >= line))
        {
            return Err(IngressError::Invalid);
        }
        self.submit_local_in_session(
            submission,
            Some(terminal.0),
            Some(terminal),
            Some(DecisionTurnMetadata {
                topology,
                line,
                nonconfidential,
            }),
        )
    }

    fn submit_local_in_session(
        &self,
        submission: LocalSubmission,
        chat_session: Option<u64>,
        terminal: Option<LocalTerminal>,
        disclosure: Option<DecisionTurnMetadata>,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        if submission.text.len() > LocalSubmission::MAX_TEXT_BYTES
            || submission.speaker.len() > 128
            || submission.request_id.len() > 128
            || submission
                .addressed
                .as_ref()
                .is_some_and(|address| address.len() > 128)
        {
            return Err(IngressError::Invalid);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::Ingress(LocalIngressWork {
            submission,
            chat_session,
            terminal,
            disclosure,
            reply,
        }))?;
        Ok(receiver)
    }

    pub fn attach_terminal(
        &self,
    ) -> Result<Receiver<Result<TerminalSession, ControllerError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::AttachTerminal(reply))?;
        Ok(receiver)
    }

    pub fn abandon_presentation(
        &self,
        id: DeliveryId,
        terminal: LocalTerminal,
    ) -> Result<(), IngressError> {
        self.send_local(LocalWork::AbandonPresentation(id, terminal))
    }

    pub fn claim_presentation(
        &self,
        id: DeliveryId,
        terminal: LocalTerminal,
        text: String,
    ) -> Result<Receiver<Result<LocalDispatchClaim, ControllerError>>, IngressError> {
        if text.len() > LocalPresentationDraft::MAX_TEXT_BYTES {
            return Err(IngressError::Invalid);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::ClaimPresentation(id, terminal, text, reply))?;
        Ok(receiver)
    }

    pub fn record_presentation(
        &self,
        completion: LocalRenderCompletion,
        chat_session: Option<u64>,
    ) -> Result<Receiver<Result<Option<LocalPresentationReceipt>, ControllerError>>, IngressError>
    {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::Rendered(completion, chat_session, reply))?;
        Ok(receiver)
    }

    pub fn propose_local_goal_review(
        &self,
        goal: &str,
    ) -> Result<Receiver<Result<(), ControllerError>>, IngressError> {
        if !(1..=128).contains(&goal.len())
            || !goal
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(IngressError::Invalid);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::GoalReview(goal.to_owned(), reply))?;
        Ok(receiver)
    }

    fn send_local(&self, work: LocalWork) -> Result<(), IngressError> {
        self.1.try_send(work).map_err(|error| match error {
            TrySendError::Full(_) => IngressError::Retryable,
            TrySendError::Disconnected(_) => IngressError::Unavailable,
        })
    }

    pub fn cancel_task(
        &self,
        task: aelia_domain::TaskId,
    ) -> Result<Receiver<Result<aelia_domain::TaskState, ControllerError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send(Control::CancelTask(task, reply))?;
        Ok(receiver)
    }

    pub fn pause(&self) -> Result<Receiver<Result<(), IngressError>>, IngressError> {
        self.request(Control::Pause)
    }
    pub fn resume(&self) -> Result<Receiver<Result<(), IngressError>>, IngressError> {
        self.request(Control::Resume)
    }
    pub fn revoke_reply(
        &self,
        scope: ConversationScope,
    ) -> Result<Receiver<Result<usize, DeliveryError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send(Control::Revoke(scope, reply))?;
        Ok(receiver)
    }

    pub fn drain(&self, deadline: Instant) -> Result<(), IngressError> {
        self.send(Control::Drain(deadline))
    }

    fn request(
        &self,
        build: impl FnOnce(SyncSender<Result<(), IngressError>>) -> Control,
    ) -> Result<Receiver<Result<(), IngressError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send(build(reply))?;
        Ok(receiver)
    }

    fn send(&self, request: Control) -> Result<(), IngressError> {
        self.0.try_send(request).map_err(|error| match error {
            TrySendError::Full(_) => IngressError::Retryable,
            TrySendError::Disconnected(_) => IngressError::Unavailable,
        })
    }
}

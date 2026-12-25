use super::control::{bind_private, connect_private};
use crate::runtime::controller::{
    ControllerError, IngestOutcome, LocalSubmission, LocalTurnStatus, elapsed_us,
};
use crate::runtime::perception::{GatewayControl, MAX_LOCAL_TERMINALS, TerminalSession};
use aelia_core::tasks::TransitionError;
use aelia_domain::{IngressError, LocalTerminal};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{self, BufRead, BufReader, IsTerminal, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, TryRecvError},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const MAX_INPUT_LINE: usize = 6 * LocalSubmission::MAX_TEXT_BYTES + 512;
const MAX_REQUEST: usize = 6 * MAX_INPUT_LINE + 512;
const MAX_RESPONSE: usize = 800_000;
const POLL: Duration = Duration::from_millis(20);
const CONTROL_WAIT: Duration = Duration::from_secs(1);
const ACK_WAIT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Text,
    Jsonl,
    Diagnostic,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Input {
    pub speaker: String,
    pub addressed: Option<String>,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<crate::runtime::cognition::decision::LocalTopology>,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    Open {
        mode: Mode,
        #[serde(default, skip_serializing_if = "is_false")]
        nonconfidential: bool,
    },
    Text {
        line: u64,
        text: String,
    },
    Submit {
        line: u64,
        input: Input,
    },
    Ack {
        delivery: u64,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Response {
    Ready,
    Turn {
        line: Option<u64>,
        display: String,
        delivery: Option<u64>,
        deferred: bool,
        failed: bool,
    },
    Settled {
        delivery: u64,
        acknowledged: bool,
    },
}

struct Wire {
    reader: BufReader<UnixStream>,
    bytes: Vec<u8>,
}

enum ReadState<T> {
    Frame(T),
    Idle,
    Closed,
}

impl Wire {
    fn new(stream: UnixStream) -> io::Result<Self> {
        stream.set_read_timeout(Some(POLL))?;
        stream.set_write_timeout(Some(ACK_WAIT))?;
        Ok(Self {
            reader: BufReader::new(stream),
            bytes: Vec::new(),
        })
    }

    fn send(&mut self, value: &impl Serialize, max: usize) -> io::Result<()> {
        let mut bytes = serde_json::to_vec(value)?;
        if bytes.len() >= max {
            return Err(protocol_error());
        }
        bytes.push(b'\n');
        self.reader.get_mut().write_all(&bytes)
    }

    fn read<T: DeserializeOwned>(&mut self, max: usize) -> io::Result<ReadState<T>> {
        match (&mut self.reader)
            .take((max - self.bytes.len()) as u64)
            .read_until(b'\n', &mut self.bytes)
        {
            Ok(_) if self.bytes.last() == Some(&b'\n') => {
                let value = serde_json::from_slice(&self.bytes)?;
                self.bytes.clear();
                Ok(ReadState::Frame(value))
            }
            Ok(0) if self.bytes.is_empty() => Ok(ReadState::Closed),
            Ok(_) => Err(protocol_error()),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                Ok(ReadState::Idle)
            }
            Err(error) => Err(error),
        }
    }

    fn receive<T: DeserializeOwned>(&mut self, max: usize, wait: Duration) -> io::Result<T> {
        let until = Instant::now() + wait;
        loop {
            match self.read(max)? {
                ReadState::Frame(value) => return Ok(value),
                ReadState::Closed => return Err(io::ErrorKind::UnexpectedEof.into()),
                ReadState::Idle if Instant::now() >= until => {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                ReadState::Idle => {}
            }
        }
    }
}

fn protocol_error() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "Invalid local Chat IPC frame.")
}
fn ingress_error(error: IngressError) -> io::Error {
    io::Error::other(format!("Local Chat unavailable: {error:?}"))
}

pub struct Endpoint {
    _socket: super::control::PrivateSocket,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl Endpoint {
    pub fn start(state: &Path, control: GatewayControl, entity: String) -> io::Result<Self> {
        let (socket, listener) = bind_private(state, "chat.sock")?;
        let stop = Arc::new(AtomicBool::new(false));
        let exit = Arc::clone(&stop);
        let worker = thread::Builder::new()
            .name("aelia-chat-listener".into())
            .spawn(move || {
                let mut workers: Vec<JoinHandle<()>> = Vec::new();
                let entity: Arc<str> = entity.into();
                while !exit.load(Ordering::Acquire) {
                    workers.retain_mut(|worker| !worker.is_finished());
                    match listener.accept() {
                        Ok((stream, _)) if workers.len() < MAX_LOCAL_TERMINALS => {
                            let control = control.clone();
                            let entity = Arc::clone(&entity);
                            let exit = Arc::clone(&exit);
                            if let Ok(worker) = thread::Builder::new()
                                .name("aelia-chat-connection".into())
                                .spawn(move || {
                                    let _ = serve_client(stream, &control, &entity, &exit);
                                })
                            {
                                workers.push(worker);
                            }
                        }
                        Ok(_) => {}
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(POLL)
                        }
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                        Err(_) => break,
                    }
                }
                for worker in workers {
                    let _ = worker.join();
                }
            })?;
        Ok(Self {
            _socket: socket,
            stop,
            worker: Some(worker),
        })
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve_client(
    stream: UnixStream,
    control: &GatewayControl,
    entity: &str,
    exit: &AtomicBool,
) -> io::Result<()> {
    let mut wire = Wire::new(stream)?;
    let Request::Open {
        mode,
        nonconfidential,
    } = wire.receive(MAX_REQUEST, CONTROL_WAIT)?
    else {
        return Err(protocol_error());
    };
    if nonconfidential && !matches!(mode, Mode::Jsonl) {
        return Err(protocol_error());
    }
    let session = control
        .attach_terminal()
        .map_err(ingress_error)?
        .recv_timeout(CONTROL_WAIT)
        .map_err(io::Error::other)?
        .map_err(io::Error::other)?;
    wire.send(&Response::Ready, MAX_RESPONSE)?;
    let mut turn = 0u64;
    let mut last_line = 0u64;
    let mut pending: Option<(u64, Instant, Receiver<_>)> = None;
    let result = (|| loop {
        if exit.load(Ordering::Acquire) {
            break Ok(());
        }
        if let Some((line, started, reply)) = &pending {
            match reply.try_recv() {
                Ok(result) => {
                    present(
                        &mut wire,
                        control,
                        &session,
                        mode,
                        (Some(*line), Some(elapsed_us(*started))),
                        result,
                    )?;
                    pending = None;
                }
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => break Err(io::ErrorKind::BrokenPipe.into()),
            }
        }
        match session.updates.try_recv() {
            Ok(result) => present(&mut wire, control, &session, mode, (None, None), result)?,
            Err(TryRecvError::Empty) => {}
            Err(TryRecvError::Disconnected) => break Ok(()),
        }
        let (line, input) = match wire.read(MAX_REQUEST)? {
            ReadState::Frame(Request::Text { line, text }) => (
                line,
                Input {
                    speaker: "cli-user".into(),
                    addressed: Some(entity.into()),
                    text,
                    topology: None,
                },
            ),
            ReadState::Frame(Request::Submit { line, input }) => (line, input),
            ReadState::Frame(_) => break Err(protocol_error()),
            ReadState::Idle => continue,
            ReadState::Closed => break Ok(()),
        };
        if pending.is_some() || line <= last_line {
            break Err(protocol_error());
        }
        last_line = line;
        turn = turn.checked_add(1).ok_or_else(protocol_error)?;
        let submission = LocalSubmission {
            speaker: input.speaker,
            addressed: input.addressed,
            text: input.text,
            request_id: format!("cli-ipc:{}:{turn}", session.terminal.0),
        };
        let started = Instant::now();
        let result = if nonconfidential || input.topology.is_some() {
            control.submit_attributed_turn(
                session.terminal,
                submission,
                input.topology.unwrap_or_default(),
                Some(line),
                nonconfidential,
            )
        } else {
            control.submit_terminal(session.terminal, true, submission)
        };
        match result {
            Ok(reply) => pending = Some((line, started, reply)),
            Err(error) => wire.send(
                &Response::Turn {
                    line: Some(line),
                    display: mode.refused(line, error),
                    delivery: None,
                    deferred: false,
                    failed: true,
                },
                MAX_RESPONSE,
            )?,
        }
    })();
    if let Some((_, _, reply)) = pending
        && let Ok(result) = reply.try_recv()
    {
        abandon(control, session.terminal, result);
    }
    for result in session.updates.try_iter() {
        abandon(control, session.terminal, result);
    }
    result
}

fn abandon(
    control: &GatewayControl,
    terminal: LocalTerminal,
    result: Result<IngestOutcome, ControllerError>,
) {
    if let Ok(outcome) = result
        && let Some(intent) = outcome.presentation
    {
        let _ = control.abandon_presentation(intent.delivery_id, terminal);
    }
}

fn present(
    wire: &mut Wire,
    control: &GatewayControl,
    session: &TerminalSession,
    mode: Mode,
    (line, latency): (Option<u64>, Option<u64>),
    result: Result<IngestOutcome, ControllerError>,
) -> io::Result<()> {
    let mut outcome = match result {
        Ok(outcome) => outcome,
        Err(error) => {
            return wire.send(
                &Response::Turn {
                    line,
                    display: mode.controller_error(line, latency, error),
                    delivery: None,
                    deferred: false,
                    failed: true,
                },
                MAX_RESPONSE,
            );
        }
    };
    if let (Some(intent), Some(text)) = (outcome.presentation.take(), outcome.local_output.take()) {
        if intent.target.terminal != session.terminal {
            return Err(protocol_error());
        }
        let claim = control
            .claim_presentation(intent.delivery_id, session.terminal, text)
            .map_err(ingress_error)?
            .recv_timeout(CONTROL_WAIT)
            .map_err(io::Error::other)?;
        match claim {
            Ok(claim) => {
                let delivery = intent.delivery_id.0;
                let (sent, completion) = claim.render(wire, |wire, text| {
                    wire.send(
                        &Response::Turn {
                            line,
                            display: mode.outcome(
                                line,
                                latency,
                                &outcome,
                                Some((text, intent.response_id.0, delivery)),
                            ),
                            delivery: Some(delivery),
                            deferred: false,
                            failed: false,
                        },
                        MAX_RESPONSE,
                    )?;
                    match wire.receive(MAX_REQUEST, ACK_WAIT)? {
                        Request::Ack {
                            delivery: acknowledged,
                        } if acknowledged == delivery => Ok(()),
                        _ => Err(protocol_error()),
                    }
                });
                let acknowledged = control
                    .record_presentation(completion, Some(session.terminal.0))
                    .ok()
                    .and_then(|reply| reply.recv_timeout(CONTROL_WAIT).ok())
                    .is_some_and(|result| matches!(result, Ok(Some(_))));
                sent?;
                return wire.send(
                    &Response::Settled {
                        delivery,
                        acknowledged,
                    },
                    MAX_RESPONSE,
                );
            }
            Err(ControllerError::Task(TransitionError::StaleAttempt) | ControllerError::Paused) => {
                outcome.status = LocalTurnStatus::Fenced
            }
            Err(error) => return Err(io::Error::other(error)),
        }
    }
    wire.send(
        &Response::Turn {
            line,
            display: mode.outcome(line, latency, &outcome, None),
            delivery: None,
            deferred: outcome.decision.outcome == aelia_domain::DecisionOutcome::Defer,
            failed: outcome.engine_error.is_some() || outcome.status == LocalTurnStatus::Fenced,
        },
        MAX_RESPONSE,
    )
}

impl Write for Wire {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.reader.get_mut().write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.reader.get_mut().flush()
    }
}

impl Mode {
    fn refused(self, line: u64, error: IngressError) -> String {
        match self {
            Self::Text | Self::Diagnostic => format!("error: {error:?}"),
            Self::Jsonl => serde_json::json!({"line":line,"status":LocalTurnStatus::Refused,"error":format!("{error:?}")}).to_string(),
        }
    }

    fn controller_error(
        self,
        line: Option<u64>,
        latency: Option<u64>,
        error: ControllerError,
    ) -> String {
        match self {
            Self::Text | Self::Diagnostic => format!("error: {error}"),
            Self::Jsonl => {
                let status = match error {
                    ControllerError::Task(TransitionError::DeadlineExpired) => {
                        LocalTurnStatus::Timeout
                    }
                    ControllerError::Task(TransitionError::StaleAttempt) => LocalTurnStatus::Fenced,
                    ControllerError::Task(_) => LocalTurnStatus::Failed,
                    _ => LocalTurnStatus::Refused,
                };
                serde_json::json!({"line":line,"status":status,"result_latency_us":latency,"error":format!("{:?}",IngressError::from(error))}).to_string()
            }
        }
    }

    fn outcome(
        self,
        line: Option<u64>,
        latency: Option<u64>,
        outcome: &IngestOutcome,
        reply: Option<(&str, u64, u64)>,
    ) -> String {
        match self {
            Self::Text => {
                if let Some((text, _, _)) = reply { text.to_owned() }
                else if let Some(error) = &outcome.engine_error { format!("AELIA diagnostic: {error}") }
                else if outcome.status == LocalTurnStatus::Fenced { "AELIA diagnostic: reply delivery fenced".into() }
                else { String::new() }
            }
            Self::Diagnostic => {
                let decision = outcome.decision.outcome.as_str();
                if let Some((text, _, _)) = reply { format!("{decision}\n{text}") }
                else if let Some(error) = &outcome.engine_error { format!("{decision}\nengine-error: {error}") }
                else if outcome.status == LocalTurnStatus::Fenced { format!("{decision}\npresentation: fenced") }
                else { decision.into() }
            }
            Self::Jsonl => serde_json::json!({
                "line":line, "sequence":outcome.sequence, "decision":outcome.decision,
                "task_id":outcome.task_id.map(|id| id.0), "output":reply.map(|(text,_,_)| text),
                "response_id":reply.map(|(_,id,_)| id), "delivery_id":reply.map(|(_,_,id)| id),
                "engine_error":outcome.engine_error, "status":outcome.status, "result_latency_us":latency,
                "engine_attempt":outcome.engine_attempt,
            }).to_string(),
        }
    }
}

enum TerminalInput {
    Send(Request),
    Invalid(u64),
    Close { interactive: bool },
}

fn input_lines(mode: Mode, send: mpsc::SyncSender<io::Result<TerminalInput>>) {
    let result = (|| -> io::Result<()> {
        let mut stdin = io::stdin().lock();
        let interactive = stdin.is_terminal();
        let mut bytes = Vec::new();
        let max = match mode {
            Mode::Text | Mode::Diagnostic => LocalSubmission::MAX_TEXT_BYTES,
            Mode::Jsonl => MAX_INPUT_LINE,
        };
        for line in 1.. {
            bytes.clear();
            let limit = max + 2;
            if (&mut stdin)
                .take(limit as u64)
                .read_until(b'\n', &mut bytes)?
                == 0
            {
                break;
            }
            let input = if bytes.len() == limit && !bytes.ends_with(b"\n") {
                stdin.skip_until(b'\n')?;
                TerminalInput::Invalid(line)
            } else if let Ok(text) = std::str::from_utf8(&bytes) {
                match mode {
                    Mode::Text | Mode::Diagnostic => match text.trim() {
                        "quit" | "exit" => break,
                        "" => continue,
                        text => TerminalInput::Send(Request::Text {
                            line,
                            text: text.into(),
                        }),
                    },
                    Mode::Jsonl => match serde_json::from_str(text)
                        .ok()
                        .filter(|_: &Input| text.trim_start().starts_with('{'))
                    {
                        Some(input) => TerminalInput::Send(Request::Submit { line, input }),
                        None => TerminalInput::Invalid(line),
                    },
                }
            } else {
                TerminalInput::Invalid(line)
            };
            if send.send(Ok(input)).is_err() {
                return Ok(());
            }
        }
        let _ = send.send(Ok(TerminalInput::Close { interactive }));
        Ok(())
    })();
    if let Err(error) = result {
        let _ = send.send(Err(error));
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn open(state: &Path, mode: Mode, nonconfidential: bool) -> io::Result<Wire> {
    let stream = connect_private(state, "chat.sock").map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("Cannot connect to AELIA Service: {error}. Start the service first."),
        )
    })?;
    let mut wire = Wire::new(stream)?;
    wire.send(
        &Request::Open {
            mode,
            nonconfidential,
        },
        MAX_REQUEST,
    )?;
    if !matches!(wire.receive(MAX_RESPONSE, CONTROL_WAIT)?, Response::Ready) {
        return Err(protocol_error());
    }
    Ok(wire)
}

pub fn interactive(state: &Path, mode: Mode, nonconfidential: bool) -> io::Result<()> {
    let mut wire = open(state, mode, nonconfidential)?;
    let (send, input) = mpsc::sync_channel(1);
    thread::Builder::new()
        .name("aelia-terminal-input".into())
        .spawn(move || input_lines(mode, send))?;
    let mut pending = false;
    let mut queued = None;
    loop {
        if queued.is_none() {
            match input.try_recv() {
                Ok(value) => queued = Some(value?),
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) if !pending => return Ok(()),
                Err(TryRecvError::Disconnected) => {}
            }
        }
        if matches!(queued, Some(TerminalInput::Close { interactive: true })) {
            return Ok(());
        }
        if !pending && let Some(input) = queued.take() {
            match input {
                TerminalInput::Send(request) => {
                    wire.send(&request, MAX_REQUEST)?;
                    pending = true;
                }
                TerminalInput::Invalid(line) => {
                    if matches!(mode, Mode::Text) {
                        eprintln!("AELIA diagnostic: invalid input on line {line}");
                    } else {
                        display(&mode.refused(line, IngressError::Invalid))?;
                    }
                }
                TerminalInput::Close { .. } => return Ok(()),
            }
        }
        if let Some((line, _, _)) = receive_turn(&mut wire, mode)?
            && line.is_some()
        {
            pending = false;
        }
    }
}

pub fn one_turn(state: &Path, input: Input) -> io::Result<()> {
    let mut wire = open(state, Mode::Diagnostic, false)?;
    wire.send(&Request::Submit { line: 1, input }, MAX_REQUEST)?;
    let until = Instant::now() + Duration::from_secs(660);
    while Instant::now() < until {
        if let Some((_, deferred, failed)) = receive_turn(&mut wire, Mode::Diagnostic)?
            && !deferred
        {
            return if failed {
                Err(io::Error::other(
                    "Local turn did not complete successfully.",
                ))
            } else {
                Ok(())
            };
        }
    }
    Err(io::Error::new(
        io::ErrorKind::TimedOut,
        "Local turn outcome is unknown; do not replay it.",
    ))
}

fn display(text: &str) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{text}")?;
    stdout.flush()
}

fn receive_turn(wire: &mut Wire, mode: Mode) -> io::Result<Option<(Option<u64>, bool, bool)>> {
    match wire.read(MAX_RESPONSE)? {
        ReadState::Idle => Ok(None),
        ReadState::Closed => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "AELIA Service disconnected; outcome may be unknown. Do not replay an in-flight turn.",
        )),
        ReadState::Frame(Response::Turn {
            line,
            display: text,
            delivery,
            deferred,
            failed,
        }) => {
            if matches!(mode, Mode::Text) && failed {
                if !text.is_empty() {
                    eprintln!("{text}");
                }
            } else if !text.is_empty() {
                display(&text)?;
            }
            if let Some(delivery) = delivery {
                wire.send(&Request::Ack { delivery }, MAX_REQUEST)?;
                if !matches!(wire.receive(MAX_RESPONSE, ACK_WAIT + CONTROL_WAIT), Ok(Response::Settled { delivery: id, acknowledged: true }) if id == delivery)
                {
                    return Err(io::Error::other(
                        "Local presentation receipt is uncertain; do not replay the reply.",
                    ));
                }
            }
            Ok(Some((line, deferred, failed)))
        }
        ReadState::Frame(_) => Err(protocol_error()),
    }
}

//! A ready-assembled, still entirely synchronous FIX session.
//!
//! [`SessionState`] plus [`SessionOutput`] is the right substrate, but it is not
//! a product: asking someone to implement a trait and wire up a codec before
//! they can send a message is friction for no reason. [`SessionDriver`] is that
//! assembly — state machine, decoder, encoder and buffers — with no I/O, no
//! timers, no tasks and no runtime.
//!
//! You own the file descriptor. Feed it bytes, drain its buffer, and write that
//! buffer however you like: `epoll`, `io_uring`, a busy-polled socket, kernel
//! bypass. Nothing here will allocate a task or block on your behalf.
//!
//! ```no_run
//! # use std::time::Instant;
//! # use babelfix_core::driver::SessionDriver;
//! # use babelfix_core::session::{Event, Progress};
//! # fn run(driver: &mut SessionDriver, fd_bytes: &[u8]) -> babelfix_core::Result<()> {
//! let mut on_event = |event: Event<'_>| {
//!   if let Event::MessageReceived { msg, .. } = event {
//!     // business logic
//!     let _ = msg;
//!   }
//!   Ok(())
//! };
//!
//! let progress = driver.on_bytes(Instant::now(), fd_bytes, &mut on_event)?;
//!
//! // Whatever the pass produced is now sitting here, ready for one write().
//! let out = driver.pending_writes();
//! // write(fd, out)...
//! out.clear();
//!
//! if progress == Progress::Close {
//!   // tear the connection down
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Timing
//!
//! [`next_deadline`](SessionDriver::next_deadline) says when
//! [`on_tick`](SessionDriver::on_tick) next has something to do — a heartbeat to
//! send, or a silent peer to give up on. Arm your loop's timeout with it, or
//! just call `on_tick` whenever you happen to come round; nothing fires early.

use std::time::Instant;

use bytes::BytesMut;
use jiff::Timestamp;

use crate::codec::{FixDecoder, FixEncoder};
use crate::message::{Dictionaries, Message};
use crate::session::{
  AcceptorHandshake, Command, Event, EventSink, InitiatorHandshake, Policy,
  Progress, SessionConfig, SessionIdentifier, SessionOutput, SessionState,
  Unstamped,
};
use crate::{Error, Result};

/// Reads the wall clock for `SendingTime`.
///
/// A plain function pointer rather than a trait: it keeps the driver free of
/// generics, and it is called once per outbound message so a caller with a
/// better clock than `Timestamp::now` — a TSC read, say — can supply it.
pub type Clock = fn() -> Timestamp;

/// The transport half of [`SessionOutput`], borrowing the caller's event sink
/// for the application half.
struct DriverOutput<'a, E> {
  encoder: &'a mut FixEncoder,
  bytes: &'a mut BytesMut,
  clock: Clock,
  sink: &'a mut E,
}

impl<E: EventSink> SessionOutput for DriverOutput<'_, E> {
  fn transmit(&mut self, msg: Unstamped<'_>) -> Result<()> {
    // At most one clock read per message, immediately before the bytes exist.
    let msg = msg.stamp(self.clock);
    self.encoder.encode(msg, self.bytes)
  }

  fn event(&mut self, event: Event<'_>) -> Result<()> {
    self.sink.event(event)
  }
}

/// What a driver needs besides the session itself.
#[derive(Clone)]
pub struct DriverConfig {
  /// The FIX versions a peer may speak, compiled once and shared.
  pub dicts: std::sync::Arc<Dictionaries>,
  /// Field separator; `None` means SOH.
  pub delimiter: Option<u8>,
  /// Read once per outbound message that has no `SendingTime`, to stamp one.
  pub clock: Clock,
  /// How long the peer has to complete the logon exchange.
  pub logon_timeout: std::time::Duration,
  /// The largest inbound frame accepted, so a peer's `BodyLength(9)` cannot
  /// make the driver buffer without bound. See
  /// [`DEFAULT_MAX_FRAME_LEN`](crate::codec::DEFAULT_MAX_FRAME_LEN).
  pub max_frame_len: usize,
}

/// The codec, buffers and clock a driver needs, independent of any session.
struct Plumbing {
  decoder: FixDecoder,
  encoder: FixEncoder,
  in_buf: BytesMut,
  out_buf: BytesMut,
  config: DriverConfig,
}

impl Plumbing {
  fn new(config: DriverConfig, decoder: FixDecoder) -> Self {
    Self {
      decoder,
      encoder: FixEncoder::new(config.delimiter),
      in_buf: BytesMut::with_capacity(8192),
      out_buf: BytesMut::with_capacity(8192),
      config,
    }
  }

  fn output<'a, E: EventSink>(
    &'a mut self,
    sink: &'a mut E,
  ) -> DriverOutput<'a, E> {
    DriverOutput {
      encoder: &mut self.encoder,
      bytes: &mut self.out_buf,
      clock: self.config.clock,
      sink,
    }
  }

  /// Carry everything into the session, including bytes that arrived alongside
  /// the Logon. Delivering those is [`EstablishedDriver::start`]'s job.
  fn into_session(mut self, state: SessionState) -> Box<SessionDriver> {
    // An acceptor decoded the Logon with the dictionary for its BeginString;
    // the session may use an alias of it, which its messages should carry.
    let dict = &state.config().dict;
    if self
      .decoder
      .dictionary()
      .is_none_or(|d| d.begin_string() == dict.begin_string())
    {
      self.decoder.set_dictionary(dict.clone());
    }
    self
      .decoder
      .set_parse_options(state.config().policy.parse_options());
    Box::new(SessionDriver {
      state,
      decoder: self.decoder,
      encoder: self.encoder,
      in_buf: self.in_buf,
      out_buf: self.out_buf,
      clock: self.config.clock,
    })
  }
}

/// The logon exchange with a codec and buffers attached, for the side that
/// opened the connection.
///
/// [`SessionDriver`] is the session proper; this is the phase before that. It
/// yields a `SessionDriver` once the peer answers.
pub struct InitiatorDriver {
  handshake: Option<InitiatorHandshake>,
  plumbing: Plumbing,
}

impl InitiatorDriver {
  /// Open a session, asking the application for our Logon with
  /// [`Event::AdminSendRequired`]. It reaches the outbound buffer when the
  /// application sends it back through [`on_command`](Self::on_command).
  pub fn start(
    session_id: SessionIdentifier,
    session: SessionConfig,
    next_in_seq_num: u64,
    config: DriverConfig,
    now: Instant,
    sink: &mut impl EventSink,
  ) -> Result<Self> {
    // The version is already known: it is the one we are asking for.
    let decoder = FixDecoder::with_dictionary(
      config.dicts.clone(),
      config.delimiter,
      session.dict.clone(),
    )
    .with_max_frame_len(config.max_frame_len)
    .with_parse_options(session.policy.parse_options());
    let mut plumbing = Plumbing::new(config, decoder);

    let logon_timeout = plumbing.config.logon_timeout;
    let handshake = {
      let mut out = plumbing.output(sink);
      InitiatorHandshake::start(
        session_id,
        session,
        next_in_seq_num,
        logon_timeout,
        now,
        &mut out,
      )?
    };

    Ok(Self {
      handshake: Some(handshake),
      plumbing,
    })
  }

  pub fn deadline(&self) -> Option<Instant> {
    self.handshake.as_ref().map(InitiatorHandshake::deadline)
  }

  pub fn on_tick(&self, now: Instant) -> Result<()> {
    match &self.handshake {
      Some(h) => h.on_timeout(now),
      None => Ok(()),
    }
  }

  /// Apply an application command: in practice, the Logon it was asked for.
  pub fn on_command(
    &mut self,
    now: Instant,
    cmd: Command,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    let handshake = self.handshake.as_mut().ok_or_else(|| {
      Error::protocol_violation("logon exchange is already complete")
    })?;
    let mut out = self.plumbing.output(sink);
    handshake.on_command(cmd, now, &mut out)
  }

  pub fn pending_writes(&mut self) -> &mut BytesMut {
    &mut self.plumbing.out_buf
  }

  pub fn has_pending_writes(&self) -> bool {
    !self.plumbing.out_buf.is_empty()
  }

  /// Feed bytes straight off the socket. Returns the established session once
  /// the peer's Logon completes the exchange, ready to be
  /// [`start`](EstablishedDriver::start)ed.
  pub fn on_bytes(
    &mut self,
    now: Instant,
    src: &[u8],
    sink: &mut impl EventSink,
  ) -> Result<Option<EstablishedDriver>> {
    self.plumbing.in_buf.extend_from_slice(src);

    // Exactly one frame completes the exchange. Anything after it belongs to
    // the session, so it travels there in `in_buf` and waits for `start`.
    if let Some(msg) =
      self.plumbing.decoder.decode(&mut self.plumbing.in_buf)?
    {
      let handshake = self.handshake.take().ok_or_else(|| {
        Error::protocol_violation("logon exchange is already complete")
      })?;
      let established = {
        let mut out = self.plumbing.output(sink);
        handshake.on_peer_logon(msg, now, &mut out)?
      };
      // Swap in a throwaway so the real plumbing — codec, buffers and any
      // bytes that arrived alongside the Logon — can move into the session.
      let config = self.plumbing.config.clone();
      let spare = Plumbing::new(
        config.clone(),
        FixDecoder::new(config.dicts.clone(), config.delimiter)
          .with_max_frame_len(config.max_frame_len),
      );
      let plumbing = std::mem::replace(&mut self.plumbing, spare);
      return Ok(Some(EstablishedDriver {
        state: *established.state,
        plumbing,
        progress: established.progress,
      }));
    }

    Ok(None)
  }
}

/// The logon exchange with a codec and buffers attached, for the side that
/// answered the connection.
///
/// Note that [`on_bytes`](Self::on_bytes) takes no event sink: until it names a
/// session there is nothing an event could be about. See
/// [`AcceptorHandshake`].
///
/// ```no_run
/// # use std::time::Instant;
/// # use babelfix_core::driver::{AcceptorDriver, DriverConfig, SessionDriver};
/// # use babelfix_core::sequencer::{Persist, SeqEvent, SeqSink, Sequencer};
/// # use babelfix_core::session::SessionConfig;
/// # fn accept(
/// #   mut hs: AcceptorDriver,
/// #   bytes: &[u8],
/// #   lookup: impl Fn(&babelfix_core::session::SessionIdentifier)
/// #     -> (SessionConfig, u64, Sequencer),
/// # ) -> babelfix_core::Result<Option<Box<SessionDriver>>> {
/// /// Starts a write for each message the sequencer numbers.
/// struct Store(Vec<u64>);
/// impl SeqSink for Store {
///   fn event(&mut self, event: SeqEvent<'_>) -> babelfix_core::Result<()> {
///     if let SeqEvent::Persist(Persist::Outbound { seq_num, .. }) = event {
///       self.0.push(seq_num);
///     }
///     Ok(())
///   }
/// }
///
/// let mut store = Store(Vec::new());
/// Ok(match hs.on_bytes(bytes)? {
///   Some(session_id) => {
///     let (config, next_in, mut seq) = lookup(session_id);
///     let mut established =
///       hs.accept(config, next_in, Instant::now(), &mut seq.sink(&mut store))?;
///     // The Logon reply was asked for, numbered and handed to the store. As
///     // each write completes, it goes out.
///     while !store.0.is_empty() {
///       let seq_num = store.0.remove(0);
///       seq.persisted(seq_num, Instant::now(), &mut established, &mut store)?;
///     }
///     // write(fd, established.pending_writes())... the Logon reply.
///     // Then start the session, which delivers anything the peer sent
///     // alongside its Logon — so build whatever that message might need
///     // to be answered on before this line, not after it.
///     let (driver, _progress) =
///       established.start(Instant::now(), &mut seq.sink(&mut store))?;
///     Some(driver)
///   }
///   None => None,   // partial frame; read more
/// })
/// # }
/// ```
pub struct AcceptorDriver {
  handshake: AcceptorHandshake,
  plumbing: Plumbing,
}

impl AcceptorDriver {
  /// Answer a connection. Nothing is sent until the peer identifies itself.
  ///
  /// Until it does there is no session, and so no
  /// [`Policy`]: the Logon is parsed tolerantly, since
  /// a Logon that cannot be parsed can only be met by closing the connection.
  /// The session's own policy applies from the next message.
  pub fn new(config: DriverConfig, now: Instant) -> Self {
    let decoder = FixDecoder::new(config.dicts.clone(), config.delimiter)
      .with_max_frame_len(config.max_frame_len)
      .with_parse_options(Policy::TOLERANT.parse_options());
    let handshake = AcceptorHandshake::new(config.logon_timeout, now);
    Self {
      handshake,
      plumbing: Plumbing::new(config, decoder),
    }
  }

  pub fn deadline(&self) -> Instant {
    self.handshake.deadline()
  }

  pub fn on_tick(&self, now: Instant) -> Result<()> {
    self.handshake.on_timeout(now)
  }

  pub fn pending_writes(&mut self) -> &mut BytesMut {
    &mut self.plumbing.out_buf
  }

  pub fn has_pending_writes(&self) -> bool {
    !self.plumbing.out_buf.is_empty()
  }

  /// The peer's Logon, for applications that authenticate on it.
  pub fn peer_logon(&self) -> Option<&Message> {
    self.handshake.peer_logon()
  }

  /// Feed bytes straight off the socket until the peer names a session.
  ///
  /// No event sink, because nothing can be emitted yet.
  pub fn on_bytes(&mut self, src: &[u8]) -> Result<Option<&SessionIdentifier>> {
    self.plumbing.in_buf.extend_from_slice(src);
    match self.plumbing.decoder.decode(&mut self.plumbing.in_buf)? {
      Some(msg) => Ok(Some(self.handshake.identify(msg)?)),
      None => Ok(None),
    }
  }

  /// Supply the settings for the session named by the peer's Logon, and the
  /// `MsgSeqNum` expected on it.
  ///
  /// The sink here hears about the exchange itself — the request for our Logon
  /// reply, and anything the state machine has to say about it. Application
  /// traffic that arrived alongside the Logon is not delivered until
  /// [`EstablishedDriver::start`].
  pub fn accept(
    self,
    session: SessionConfig,
    next_in_seq_num: u64,
    now: Instant,
    sink: &mut impl EventSink,
  ) -> Result<EstablishedDriver> {
    let AcceptorDriver {
      handshake,
      mut plumbing,
    } = self;

    let established = {
      let mut out = plumbing.output(sink);
      handshake.accept(session, next_in_seq_num, now, &mut out)?
    };

    Ok(EstablishedDriver {
      state: *established.state,
      plumbing,
      progress: established.progress,
    })
  }
}

/// A FIX session with its codec and buffers attached, driven synchronously.
pub struct SessionDriver {
  state: SessionState,
  decoder: FixDecoder,
  encoder: FixEncoder,
  /// Bytes received but not yet framed into a complete message.
  in_buf: BytesMut,
  /// Encoded messages waiting to be written to the peer.
  out_buf: BytesMut,
  clock: Clock,
}

impl SessionDriver {
  /// Assemble a driver around a session whose logon exchange has completed.
  ///
  /// `delimiter` is the field separator; `None` means the wire default, SOH.
  /// `clock` is read once per outbound message to stamp `SendingTime`.
  pub fn new(
    state: SessionState,
    dicts: std::sync::Arc<Dictionaries>,
    delimiter: Option<u8>,
    clock: Clock,
  ) -> Self {
    let dict = state.config().dict.clone();
    let options = state.config().policy.parse_options();
    Self {
      state,
      decoder: FixDecoder::with_dictionary(dicts, delimiter, dict)
        .with_parse_options(options),
      encoder: FixEncoder::new(delimiter),
      in_buf: BytesMut::with_capacity(8192),
      out_buf: BytesMut::with_capacity(8192),
      clock,
    }
  }

  pub fn config(&self) -> &SessionConfig {
    self.state.config()
  }

  pub fn state(&self) -> &SessionState {
    &self.state
  }

  /// When [`on_tick`](Self::on_tick) next has work to do.
  pub fn next_deadline(&self) -> Option<Instant> {
    self.state.next_deadline()
  }

  /// Encoded bytes waiting for the peer.
  ///
  /// Write them and then `clear()`. They are not cleared for you, so a partial
  /// write can be handled by advancing the buffer instead.
  pub fn pending_writes(&mut self) -> &mut BytesMut {
    &mut self.out_buf
  }

  /// Whether anything is waiting to be written.
  pub fn has_pending_writes(&self) -> bool {
    !self.out_buf.is_empty()
  }

  /// Complete the logon exchange: process the peer's Logon and ask for the
  /// synchronisation TestRequest.
  pub fn start(
    &mut self,
    logon: Message,
    now: Instant,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    let mut out = DriverOutput {
      encoder: &mut self.encoder,
      bytes: &mut self.out_buf,
      clock: self.clock,
      sink,
    };
    self.state.start(logon, now, &mut out)
  }

  /// Ask for our Logon, for a hand-rolled logon exchange. See
  /// [`SessionState::request_logon`].
  pub fn request_logon(&mut self, sink: &mut impl EventSink) -> Result<()> {
    let mut out = DriverOutput {
      encoder: &mut self.encoder,
      bytes: &mut self.out_buf,
      clock: self.clock,
      sink,
    };
    self.state.request_logon(&mut out)
  }

  /// Feed bytes straight off the socket.
  ///
  /// Frames whatever complete messages they contain and runs each through the
  /// session; a partial frame is retained until the rest arrives. Stops at the
  /// first message that ends the session, leaving any bytes after it unread.
  ///
  /// A frame that cannot be parsed does not end the session: it goes to
  /// [`SessionState::on_invalid_message`], which ignores it if it is garbled
  /// and otherwise rejects it. An `Err` from here is fatal.
  pub fn on_bytes(
    &mut self,
    now: Instant,
    src: &[u8],
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    self.in_buf.extend_from_slice(src);

    loop {
      let decoded = self.decoder.decode(&mut self.in_buf);
      let mut out = DriverOutput {
        encoder: &mut self.encoder,
        bytes: &mut self.out_buf,
        clock: self.clock,
        sink,
      };
      let progress = match decoded {
        Ok(Some(msg)) => self.state.on_message(msg, now, &mut out)?,
        Ok(None) => return Ok(Progress::Continue),
        // The decoder has consumed the bad frame; the next may be fine.
        Err(Error::Parse(e)) => {
          self.state.on_invalid_message(&e, now, &mut out)?
        }
        Err(e) => return Err(e),
      };
      if progress.is_close() {
        return Ok(Progress::Close);
      }
    }
  }

  /// Apply an application command.
  pub fn on_command(
    &mut self,
    now: Instant,
    cmd: Command,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    let mut out = DriverOutput {
      encoder: &mut self.encoder,
      bytes: &mut self.out_buf,
      clock: self.clock,
      sink,
    };
    self.state.on_command(cmd, now, &mut out)
  }

  /// Advance time. Safe to call whenever; nothing fires before its deadline.
  pub fn on_tick(
    &mut self,
    now: Instant,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    let mut out = DriverOutput {
      encoder: &mut self.encoder,
      bytes: &mut self.out_buf,
      clock: self.clock,
      sink,
    };
    self.state.on_timeout(now, &mut out)
  }

  /// The peer closed the connection without logging out.
  pub fn on_peer_closed(
    &mut self,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    let mut out = DriverOutput {
      encoder: &mut self.encoder,
      bytes: &mut self.out_buf,
      clock: self.clock,
      sink,
    };
    self.state.on_peer_closed(&mut out)
  }
}

impl std::fmt::Debug for SessionDriver {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("SessionDriver")
      .field("state", &self.state)
      .field("in_buf", &self.in_buf.len())
      .field("out_buf", &self.out_buf.len())
      .finish()
  }
}

/// A session that has been negotiated but has not yet delivered anything.
///
/// The step exists because of what the handshake leaves behind. It decodes
/// exactly one frame, so a peer that sent its Logon and its first real message
/// in one segment — which TCP makes routine — leaves that message sitting in
/// the input buffer. Nothing else will decode it: no timer reads input, so it
/// stays invisible until the next thing arrives, which for an otherwise idle
/// session is the peer's next heartbeat.
///
/// Draining it during the handshake would fix the stall and introduce a
/// quieter problem, because a carried message is still a message the
/// application may have to answer. Only the caller knows when its application
/// has somewhere to reply — a session handle, a registration, whatever it
/// builds around the driver — and that cannot exist before the driver does.
///
/// So the drain is [`start`](Self::start), and a [`SessionDriver`] cannot be
/// obtained without it. Forgetting is a compile error rather than a message
/// stranded for a heartbeat interval.
pub struct EstablishedDriver {
  state: SessionState,
  plumbing: Plumbing,
  progress: Progress,
}

impl EstablishedDriver {
  /// Who the two sides agreed they are.
  pub fn session_id(&self) -> &SessionIdentifier {
    self.state.session_id()
  }

  /// The negotiated settings.
  pub fn config(&self) -> &SessionConfig {
    self.state.config()
  }

  /// The state machine, for its sequence numbers.
  pub fn state(&self) -> &SessionState {
    &self.state
  }

  /// What the exchange itself concluded, before anything carried is seen.
  pub fn progress(&self) -> Progress {
    self.progress
  }

  /// Apply an application command: in practice, the Logon reply it was asked
  /// for, and whatever the exchange asked for after it.
  pub fn on_command(
    &mut self,
    now: Instant,
    cmd: Command,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    let mut out = self.plumbing.output(sink);
    let progress = self.state.on_command(cmd, now, &mut out)?;
    if progress.is_close() {
      self.progress = progress;
    }
    Ok(progress)
  }

  /// The Logon reply, once it has been sent, waiting for one write. Write it
  /// before [`start`](Self::start): the peer is owed its answer ahead of
  /// anything its own carried message provokes.
  pub fn pending_writes(&mut self) -> &mut BytesMut {
    &mut self.plumbing.out_buf
  }

  pub fn has_pending_writes(&self) -> bool {
    !self.plumbing.out_buf.is_empty()
  }

  /// Begin the session, delivering whatever arrived alongside the Logon.
  ///
  /// Nothing is delivered if the exchange itself concluded the session is
  /// over; the driver is still returned, because it holds the bytes saying so.
  pub fn start(
    self,
    now: Instant,
    sink: &mut impl EventSink,
  ) -> Result<(Box<SessionDriver>, Progress)> {
    let Self {
      state,
      plumbing,
      progress,
    } = self;
    let mut driver = plumbing.into_session(state);
    if progress.is_close() {
      return Ok((driver, progress));
    }
    // An empty slice appends nothing, then `on_bytes` decodes what the
    // handshake left in the input buffer.
    let progress = driver.on_bytes(now, &[], sink)?;
    Ok((driver, progress))
  }
}

impl crate::sequencer::CommandTarget for InitiatorDriver {
  fn on_command(
    &mut self,
    now: Instant,
    cmd: Command,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    InitiatorDriver::on_command(self, now, cmd, sink)
  }
}

impl crate::sequencer::CommandTarget for EstablishedDriver {
  fn on_command(
    &mut self,
    now: Instant,
    cmd: Command,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    EstablishedDriver::on_command(self, now, cmd, sink)
  }
}

impl crate::sequencer::CommandTarget for SessionDriver {
  fn on_command(
    &mut self,
    now: Instant,
    cmd: Command,
    sink: &mut impl EventSink,
  ) -> Result<Progress> {
    SessionDriver::on_command(self, now, cmd, sink)
  }
}

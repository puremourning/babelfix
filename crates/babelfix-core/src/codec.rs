//! Wire framing: splitting a byte stream into [`Message`]s and back again.
//!
//! Both halves are ordinary synchronous functions over [`bytes::BytesMut`].
//! There is no runtime here and no trait to implement — [`FixDecoder::decode`]
//! takes whatever bytes you have and returns a message once one is complete,
//! and [`FixEncoder::encode`] appends a message's wire form to a buffer.
//!
//! `babelfix-tokio` wraps these in [`tokio_util::codec`] `Decoder`/`Encoder`
//! impls so they can be used with `Framed`, but nothing about them requires it.
//!
//! # Framing
//!
//! A FIX message is `BeginString(8)`, `BodyLength(9)`, the body, then
//! `CheckSum(10)`. `BodyLength` covers everything between the end of tag 9 and
//! the start of tag 10, so the frame boundary is known once the header has been
//! read. The frame is then parsed, which verifies `BodyLength` and `CheckSum`.
//!
//! A frame that fails is consumed and reported as an [`Error::Parse`](crate::Error::Parse): either
//! garbled, to be ignored, or rejectable, to be answered with a `Reject(35=3)`
//! (FIX Session Layer §4.5.2, §4.5.4). Either way decoding can go on. Bytes
//! that do not start a frame at all — the remains of a frame whose
//! `BodyLength` was wrong, say — are skipped up to the next `8=` that follows
//! a delimiter, and reported as garbled too.
//!
//! A decoded message keeps the frame's bytes — split off the input buffer and
//! frozen, not copied — and its fields point into them.
//!
//! [`tokio_util::codec`]: https://docs.rs/tokio-util/latest/tokio_util/codec/

use std::sync::Arc;

use bytes::BytesMut;
use tracing::debug;

use crate::Result;
use crate::message::{
  Dictionaries, Dictionary, Message, ParseError, ParseOptions,
};

/// The field separator FIX uses on the wire: ASCII SOH.
pub const SOH: u8 = crate::message::SOH;

/// `10=nnn<SOH>`
const CHECKSUM_FIELD_LEN: usize = 7;

/// The largest frame a [`FixDecoder`] accepts unless told otherwise: 4 MiB.
pub const DEFAULT_MAX_FRAME_LEN: usize = 4 << 20;

/// Splits a byte stream into [`Message`]s.
///
/// The decoder latches the FIX version named by the first message's
/// `BeginString` and holds every later message to it, so a session cannot
/// silently change version mid-stream.
#[derive(Clone)]
pub struct FixDecoder {
  dicts: Arc<Dictionaries>,
  delimiter: u8,
  dict: Option<Arc<Dictionary>>,
  max_frame_len: usize,
  options: ParseOptions,
}

impl FixDecoder {
  /// A decoder that takes its FIX version from the first message it sees.
  ///
  /// `delimiter` is the field separator; pass `None` for the wire default
  /// [`SOH`]. A printable delimiter such as `b'|'` is convenient in tests and
  /// logs.
  pub fn new(dicts: Arc<Dictionaries>, delimiter: Option<u8>) -> Self {
    Self {
      dicts,
      delimiter: delimiter.unwrap_or(SOH),
      dict: None,
      max_frame_len: DEFAULT_MAX_FRAME_LEN,
      options: ParseOptions::default(),
    }
  }

  /// A decoder pinned to a known version, for a session that has already
  /// negotiated one.
  pub fn with_dictionary(
    dicts: Arc<Dictionaries>,
    delimiter: Option<u8>,
    dict: Arc<Dictionary>,
  ) -> Self {
    Self {
      dicts,
      delimiter: delimiter.unwrap_or(SOH),
      dict: Some(dict),
      max_frame_len: DEFAULT_MAX_FRAME_LEN,
      options: ParseOptions::default(),
    }
  }

  /// Refuse frames longer than `max` bytes, BeginString to CheckSum, rather
  /// than buffering whatever a peer's `BodyLength(9)` claims. The default is
  /// [`DEFAULT_MAX_FRAME_LEN`].
  pub fn with_max_frame_len(mut self, max: usize) -> Self {
    self.max_frame_len = max;
    self
  }

  /// Parse each frame under `options`, rather than the defaults.
  pub fn with_parse_options(mut self, options: ParseOptions) -> Self {
    self.options = options;
    self
  }

  /// Change the options for frames decoded from now on: for a decoder that
  /// learns which session it serves after it has started.
  pub fn set_parse_options(&mut self, options: ParseOptions) {
    self.options = options;
  }

  /// The options each frame is parsed under.
  pub fn parse_options(&self) -> ParseOptions {
    self.options
  }

  /// The largest frame this decoder accepts.
  pub fn max_frame_len(&self) -> usize {
    self.max_frame_len
  }

  /// Decode with `dict` from now on: for an acceptor that latched onto the
  /// dictionary for the peer's BeginString, and has since learnt that the
  /// session uses an [alias](Dictionary::alias) of it.
  pub fn set_dictionary(&mut self, dict: Arc<Dictionary>) {
    self.dict = Some(dict);
  }

  /// The dictionary this decoder has latched onto, if it has seen a message.
  pub fn dictionary(&self) -> Option<&Arc<Dictionary>> {
    self.dict.as_ref()
  }

  /// The field separator this decoder splits on.
  pub fn delimiter(&self) -> u8 {
    self.delimiter
  }

  /// Take one complete message off the front of `data`, if there is one.
  ///
  /// Returns `Ok(None)` when `data` holds only a partial frame — call again
  /// once more bytes have arrived. Consumed bytes are split off `data`;
  /// anything left is the start of the next frame.
  ///
  /// An [`Error::Parse`](crate::Error::Parse) means the bytes it describes have been consumed, and
  /// the caller may call again for the next frame. Any other error is fatal.
  pub fn decode(&mut self, data: &mut BytesMut) -> Result<Option<Message>> {
    let frame = match frame(data, self.delimiter, self.max_frame_len) {
      Ok(Some(frame)) => frame,
      Ok(None) => return Ok(None),
      Err(why) => {
        let skipped = resync(data, self.delimiter);
        let mut e = ParseError::garbled(format!(
          "{why}; skipped {} bytes",
          skipped.len()
        ));
        e.wire = skipped;
        return Err(e.into());
      }
    };
    if data.len() < frame.len {
      return Ok(None);
    }

    let dict = match &self.dict {
      Some(dict) => dict.clone(),
      None => {
        let Some(dict) = self
          .dicts
          .for_begin_string(&data[frame.begin_string.clone()])
        else {
          let mut e = ParseError::garbled(format!(
            "Unknown FIX version {}",
            String::from_utf8_lossy(&data[frame.begin_string.clone()])
          ));
          e.wire = data.split_to(frame.len).freeze();
          return Err(e.into());
        };
        let dict = dict.clone();
        self.dict = Some(dict.clone());
        dict
      }
    };

    let bytes = data.split_to(frame.len).freeze();
    let msg = Message::parse_with(&dict, bytes, self.delimiter, self.options)?;

    debug!("Decoded FIX message: {msg}");
    Ok(Some(msg))
  }
}

/// Drop bytes from the front of `data` up to the next possible frame start: an
/// `8=` following a delimiter. Returns what was dropped.
///
/// At least one byte goes, so that a frame start that failed is not found
/// again. With no frame start in sight, everything goes but the `8` of a
/// trailing delimiter and `8`, which may begin one when more arrives.
fn resync(data: &mut BytesMut, delimiter: u8) -> bytes::Bytes {
  let start = data
    .windows(3)
    .position(|w| w[0] == delimiter && &w[1..] == b"8=")
    .map(|i| i + 1)
    .unwrap_or_else(|| {
      let keep = match data.as_ref() {
        [.., d, b'8'] if *d == delimiter => 1,
        _ => 0,
      };
      data.len() - keep
    })
    .max(1)
    .min(data.len());
  data.split_to(start).freeze()
}

/// Where the first frame in a buffer is.
struct Frame {
  begin_string: std::ops::Range<usize>,
  /// The whole frame, through CheckSum's delimiter.
  len: usize,
}

/// Find the first frame's extent from its `8=...|9=...|` prefix. `None` if
/// the prefix has not fully arrived yet. A frame longer than `max` — or a
/// buffer that has grown past `max` without a prefix — is an error, so a peer
/// cannot make the caller buffer without bound.
fn frame(
  data: &[u8],
  delimiter: u8,
  max: usize,
) -> std::result::Result<Option<Frame>, String> {
  let too_long = || format!("frame exceeds the {max} byte limit");
  let incomplete = || {
    if data.len() > max {
      Err(too_long())
    } else {
      Ok(None)
    }
  };
  // Not even the start of a BeginString: no frame can begin here.
  if !b"8=".starts_with(&data[..data.len().min(2)]) {
    return Err("Expected BeginString(8) first".into());
  }
  let Some(begin_end) = data.iter().position(|&c| c == delimiter) else {
    return incomplete();
  };
  let begin_string = 2..begin_end;

  let rest = &data[begin_end + 1..];
  if !b"9=".starts_with(&rest[..rest.len().min(2)]) {
    return Err("Expected BodyLength(9) second".into());
  }
  let Some(length_end) = rest.iter().position(|&c| c == delimiter) else {
    return incomplete();
  };
  let body_length = std::str::from_utf8(&rest[2..length_end])
    .ok()
    .and_then(|s| s.parse::<usize>().ok())
    .ok_or("Invalid BodyLength(9)")?;

  let header_len = begin_end + 1 + length_end + 1;
  // BodyLength comes off the wire: never trust it to stay in bounds.
  let len = header_len
    .checked_add(body_length)
    .and_then(|l| l.checked_add(CHECKSUM_FIELD_LEN))
    .filter(|&l| l <= max)
    .ok_or_else(too_long)?;
  Ok(Some(Frame { begin_string, len }))
}

/// Serialises [`Message`]s onto the wire, computing `BodyLength` and
/// `CheckSum`.
#[derive(Clone)]
pub struct FixEncoder {
  delimiter: u8,
}

impl Default for FixEncoder {
  /// An encoder writing SOH.
  fn default() -> Self {
    Self::new(None)
  }
}

impl FixEncoder {
  /// An encoder writing `delimiter` between fields: SOH if `None`. Any other
  /// delimiter is for display and tests; the checksum is computed as if it
  /// were SOH.
  pub fn new(delimiter: Option<u8>) -> Self {
    Self {
      delimiter: delimiter.unwrap_or(SOH),
    }
  }

  /// Append `msg`'s wire form to `dst`.
  ///
  /// Takes the message by reference: the caller usually still needs it, to hand
  /// to the application as a record of what was sent.
  pub fn encode(&mut self, msg: &Message, dst: &mut BytesMut) -> Result<()> {
    if self.delimiter == SOH {
      msg.encode(dst);
    } else {
      msg.encode_delimited(dst, self.delimiter);
    }
    debug!("Encoded FIX message: {msg}");
    Ok(())
  }
}

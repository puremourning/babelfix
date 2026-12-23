//! A negative quantity on an ExecutionReport is valid FIX: every float type,
//! Qty included, "may contain negative values unless explicitly specified
//! otherwise", and none of the ExecutionReport's quantities says otherwise. So
//! the session delivers it, and it is the application, reading the quantity as
//! unsigned, that refuses it: with a DontKnowTrade(35=Q), not a session
//! Reject(35=3). Run with `cargo test -p babelfix --features decimix`.
#![cfg(feature = "decimix")]
#![allow(dead_code, unused_imports, unused_macros, unused_variables)]

use babelfix as fix;
use std::sync::Arc;

use decimix::UDec19;
use googletest::prelude::*;

mod matchers;
mod session;

use fix::message::{Decimal, FieldError, ValueError};
use fix::schema::tags as Fields;
use matchers::*;
use session::raw::{RawMessage, RawPeer};
use session::{DICTS, SessionOptions};

fn fix44() -> Arc<fix::message::Dictionary> {
  DICTS.get("FIX.4.4").unwrap().clone()
}

/// A fill whose LastQty(32) is negative is delivered as an application
/// message. Read as unsigned, LastQty is out of range, and the application
/// answers with a DontKnowTrade carrying DKReason(127) Other: no DKReason
/// describes a negative quantity.
#[test_log::test(tokio::test)]
async fn a_negative_last_qty_is_delivered_and_answered_with_dont_know_trade()
-> anyhow::Result<()> {
  let (session_id, server, port) =
    session::serve("BUYSIDE", SessionOptions::default(), "BROKER", fix44())
      .await?;

  let mut broker =
    RawPeer::connect_and_logon(port, fix44(), "BROKER", "BUYSIDE").await?;
  session::wait_for_session(&server, &session_id).await?;
  let mut server = server.lock().await;
  let buyside = server.session(&session_id).unwrap();
  buyside.settle().await?;

  broker
    .send(
      RawMessage::new("8")
        .body(Fields::OrderID, "ORD-1")
        .body(Fields::ExecID, "EXEC-1")
        .body(Fields::ExecType, "F")
        .body(Fields::OrdStatus, "1")
        .body(Fields::Symbol, "AAPL")
        .body(Fields::Side, "1")
        .body(Fields::OrderQty, "200")
        .body(Fields::LastQty, "-100")
        .body(Fields::LastPx, "150.25")
        .body(Fields::LeavesQty, "100")
        .body(Fields::CumQty, "100")
        .body(Fields::AvgPx, "150.25"),
    )
    .await?;

  let fix::session::SessionEvent::MessageReceived { msg: fill, .. } = buyside
    .next_event_matching(&matches_pattern!(
      &fix::session::SessionEvent::MessageReceived { msg: ref anything(), .. }
    ))
    .await?
  else {
    anyhow::bail!("Expected the fill. Events: {:#?}", buyside.events);
  };

  // The application's side of it.
  let dk = {
    use fix::schema::{codesets, fields::*};
    let body = fill.body();
    let unsigned: Result<UDec19, _> = body.req_as(LastQty);
    assert_eq!(
      unsigned,
      Err(FieldError::value(Fields::LastQty, ValueError::OutOfRange))
    );
    let last_qty: Decimal<'_> = body.req(LastQty)?;
    assert!(last_qty.is_negative());

    let mut dk = fix::message::Message::new(&fix44(), "Q");
    dk.body_mut()
      .set(OrderID, body.req(OrderID)?)
      .set(ExecID, body.req(ExecID)?)
      .set(DKReason, codesets::DKReason::Other)
      .set(Symbol, body.req(Symbol)?)
      .set(Side, body.req(Side)?)
      .set(LastQty, last_qty)
      .set(LastPx, body.req(LastPx)?)
      .set(Text, "LastQty(32) is negative");
    dk
  };
  buyside
    .command(fix::session::SessionCommand::Send(dk))
    .await?;

  // The first thing the broker hears is the DontKnowTrade: there was no
  // session Reject before it.
  let dk = broker.recv().await?;
  verify_that!(
    &dk,
    all!(
      message::tag(Fields::MsgType, eq("Q")),
      message::tag(Fields::OrderID, eq("ORD-1")),
      message::tag(Fields::ExecID, eq("EXEC-1")),
      message::tag(Fields::DKReason, eq("Z")),
      message::tag(Fields::Symbol, eq("AAPL")),
      message::tag(Fields::Side, eq("1")),
      message::tag(Fields::LastQty, eq("-100")),
      message::tag(Fields::LastPx, eq("150.25")),
      message::tag(Fields::Text, eq("LastQty(32) is negative")),
    )
  )
  .map_err(|e| anyhow::anyhow!("{e}"))?;

  Ok(())
}

# FIX session layer conformance

Known deviations of the babelfix session layer from the *FIX Session Layer
Technical Specification* (Errata November 2020), cross-referenced against the
*FIX Session Layer Test Cases* (June 2020).

References are written `S§4.5.2` for a specification section and `TC 10a` for a
test case scenario. **M** marks a requirement the specification states as
*must*/*shall* or the test cases document marks Mandatory.

Behaviour that *is* implemented and conformant is covered by the integration
tests in `crates/babelfix/tests/session_*_test.rs` and the sans-io tests in
`crates/babelfix-core/tests/`; each test's doc comment states the rule it pins
down.

Source references name a file rather than a line: the protocol lives in
`babelfix-core` and the transport in `babelfix-tokio`, and line numbers in a
document rot on the next edit.

## Scope

The following are deliberately not implemented and are not listed as
deviations:

| Feature | Reference |
|---|---|
| `NextExpectedMsgSeqNum(789)` synchronisation | S§4.4.1, S§4.7.1 |
| `ResetSeqNumFlag(141)` session reset | S§4.4.2, S§4.4.3 |
| LFIXT session profile | S§5.4 |
| Application layer encryption | S§4.3.3, TC 17 |
| Third party addressing | S§6.2, TC 18 |
| `XMLnonFIX(35=n)` | S§9.8 |
| `TestMessageIndicator(464)` validation | S§4.3.2 |
| `MaxMessageSize(383)` negotiation | S§4.3.6 |

## Policy

Some rules are commonly broken by counterparties that otherwise work, and a
session can be told to let them pass: `SessionConfig::policy`, a
`session::Policy` of one flag per rule. `Policy::STRICT_CONFORMANCE` applies
every rule as the specification states it; `Policy::TOLERANT`, the default,
relaxes them all. Where a rule below depends on the policy, it says so. The
deviations listed are those that remain under `STRICT_CONFORMANCE`.

## Deviations

### 1. SequenceReset-Reset is unsupported — **M**

*S§4.8.6, S§4.8.8 Table 3, TC 11.* `handle_session_message`
(`babelfix-core/src/session/state.rs`) requires `GapFillFlag(123)` to be present
and equal to `Y`. An absent flag and `123=N` both end the session with a
Logout saying SequenceReset-Reset is not supported.

`GapFillFlag` is an optional field whose default is Reset, and Reset is
mandatory to support: accept the message without regard to its `MsgSeqNum`;
`NewSeqNo > NextNumIn` sets `NextNumIn`; `NewSeqNo = NextNumIn` is accepted with
a warning; `NewSeqNo < NextNumIn` is rejected with `SessionRejectReason(373)` of
5 and leaves `NextNumIn` unchanged.

### 2. Garbled messages — conformant

*S§4.5.2, TC 2d, 2m, 3b, 3c, 3e.* A garbled message is ignored without
incrementing `NextNumIn`; the next valid message reveals the gap and is
recovered normally. The decoder (`babelfix-core/src/codec.rs`) consumes the
bad frame, and resynchronises on the next `8=` after a delimiter when the
bytes do not form a frame at all — the remains of one whose `BodyLength(9)` was
wrong, for example. A `BeginString(8)` other than the session's is garbled.

The parser only calls a message rejectable once its framing has passed, so a
message damaged in transit is never rejected (and its sequence number lost).

The specification recommends detecting a garbled message retransmitted
indefinitely. Recovery here never asks twice for the same gap (a
`ResendRequest` is not re-sent while one is outstanding), so there is no loop
to detect; the corresponding weakness is that a gap whose retransmission is
itself garbled stays open until the session is restarted.

### 3. `Reject(35=3)` is generated for parse and session-field errors only — **M**

*S§4.5.4 and many test cases.* An in-sequence message is rejected, and counted
in `NextNumIn`, when:

| Condition | `SessionRejectReason(373)` | Reference |
|---|---|---|
| Parse errors: empty value, tag out of order, data field misplaced, `NumInGroup` count wrong | 4, 6, 14, 16 | TC 14g, 14j |
| A group instance not starting with its first field, under `Policy::require_group_delimiter_first` | 15 | TC 14i |
| An unknown tag inside a group instance ends the group, so the count fails, under `Policy::unknown_tags_close_groups` | 16 | |
| A field the session reads is missing or malformed (`TestReqID`, `BeginSeqNo`, `EndSeqNo`, `NewSeqNo`, `GapFillFlag`) | 1, 5, 6 | TC 14b |
| A `ResendRequest` range that cannot be satisfied | 5 | |
| Gap fill not advancing the sequence number | 5 | TC 10e |
| `MsgType(35)` not in the dictionary, under `Policy::reject_unknown_msg_types` | 11 | TC 2q |
| Tag appears more than once, group fields out of order, under `Policy::validate_strict` | 13, 15 | TC 14h |

A rejectable message beyond `NextNumIn` is treated as a gap, and rejected when
it is resent. One without a readable `MsgSeqNum` ends the session (item 7).

Still missing:

| Condition | `SessionRejectReason(373)` | Reference |
|---|---|---|
| Required tag missing on an application message | 1 | TC 14b |
| `PossDupFlag=Y` without `OrigSendingTime(122)` | 1 | TC 2g |
| Value out of range on an application message | 5 | TC 14e |
| SequenceReset-Reset lowering the sequence number | 5 | TC 11c |
| CompID problem | 9 | TC 2k |
| `SendingTime(52)` accuracy | 10 | TC 2o, 2f |

A message is not checked against its dictionary definition for required
fields.

### 4. `OrigSendingTime(122)` is not checked on a possible duplicate — **M**

*S§4.8.7, TC 2e.* A message below `NextNumIn` with `PossDupFlag=Y` is
ignored, and the session continues; without it, the session ends with a Logout
(S§4.8.1).

There is no validation that `OrigSendingTime(122)` is present
and no later than `SendingTime(52)` (TC 2f, 2g).

### 5. Inbound `Reject` is discarded — **M**

*S§4.5.4, TC 7.* `dispatch_message`'s catch-all admin arm
(`babelfix-core/src/session/state.rs`) ignores a `Reject(35=3)`. Sequence
number handling is correct — the message is counted and the session continues
— but the application is only told through `Event::RawMessageReceived`, which
is meant for auditing, not through an event of its own.

`BusinessMessageReject(35=j)` is an application message
(`Message::is_admin`, `babelfix-core/src/message/view.rs`) and is delivered
as `Event::MessageReceived`.

### 6. Simultaneous resend requests — conformant

*TC 20.* A `ResendRequest` that arrives while one is being serviced is queued,
and its `Event::ResendRequest` raised when the current replay completes
(`babelfix-core/src/session/state.rs`).

### 7. A missing `MsgSeqNum` — conformant

*S§4.5.3.* A message without a readable `MsgSeqNum(34)`, whether it parsed or
not, ends the session with a Logout naming the field.

### 8. Message-level identity and timestamp validation is absent — **M**

*S§4.2.2, S§4.2.3, S§4.5.2, TC 2i, 2k, 2n, 2o.* Marked by the `TODO` at
`babelfix-core/src/session/state.rs`. Specifically:

* `SenderCompID(49)` and `TargetCompID(56)` are not checked against the session
  on a per-message basis. A discrepancy should produce a `Reject` with
  `SessionRejectReason(373)` of 9 followed by a Logout.
* `SendingTime(52)` is not validated. There is no SendingTimeThreshold concept,
  so a message from a peer with a badly skewed clock is accepted.
* `BeginString(8)` is validated per message, and a mismatch is ignored as a
  garbled message (item 2) rather than answered with the Logout S§4.2.2 asks
  for. The decoder (`babelfix-core/src/codec.rs`) latches the version of the
  first message and `Message::parse` rejects a later one whose `BeginString`
  differs.

### 9. The Logout initiator does not wait for the acknowledgement

*S§4.6, S§4.6.1, TC 12.* The messages are correct — a Logout is sent before the
transport layer is closed, and an inbound Logout is acknowledged exactly once —
but there is no Logout Pending state and no LogoutAckThreshold timer. The
initiator closes the connection immediately after transmitting, so a peer that
wanted to gap fill outstanding messages before agreeing to the logout has no
opportunity to do so.

The heartbeat timeout Logout (`babelfix-core/src/session/state.rs`) closes
immediately for the same reason.

A related edge: `Command::Disconnect` routes its Logout through
`SessionState::send`, which queues outbound messages while a resend is in
progress. Disconnecting mid-resend therefore queues the Logout and then breaks
out of the loop, so nothing is transmitted.

### 10. `HeartBtInt(108)` is not negotiated — **M**

*S§4.3.4, S§4.3.5.* Each peer uses its own configured interval. The value in
the inbound Logon is never read, and the acceptor echoes its own value rather
than the initiator's (`logon_message`, `babelfix-core/src/session/handshake.rs`). The specification
requires both peers to use the same value within a connection.

`HeartBtInt=0`, meaning heartbeats are disabled, is not handled.

Related, from *S§4.5.5*: the TestRequestThreshold is fixed at two heartbeat
intervals and dead peer detection at three
(`babelfix-core/src/session/state.rs`), with no configuration. The
specification recommends a threshold between 1.2 and 2.0 intervals, agreed
out of band.

### 11. Smaller items

* `DefaultApplVerID(1137)` on an outbound FIXT Logon is the session
  dictionary's application version: `10` for `FIX.Latest`, `9` for the
  `FIX.5.0SP2` alias (`Dictionary::alias`). The peer's value is not read, so
  the application version state of *S§5.3* (message type defaults, per
  message `ApplVerID(1128)`) is not kept. `EncryptMethod(98)` on an inbound
  Logon is not validated.
* Gap fills do not carry `PossDupFlag=Y`. *S§4.8.4* requires it on any message
  sent in response to a `ResendRequest`. Receivers do not generally depend on
  it, but most engines set it.

# Plecto host ABI revision 1

The [ABI schema](../abi/revision1.json) defines the little-endian layout used by a host and the reference core.
The ABI is independent of the [network format](wire-0.1.md) and package releases. Generate the C and Go constants
with `python3 abi/generate.py --out <directory>`.

The initial reference slice implements ATTACH and its first header-read request. The schema gives the two records
separate event and action IDs. ATTACH supplies a configured connection slot and its positive generation.
The slot must be vacant. The host owns the connected stream. The request includes an operation ID, the same slot
and generation, and a metadata word asking for 12 bytes. The host copies any action data it needs after the next call.

Each record has eight 32-bit words. Metadata offsets are relative to the corresponding input or output region.
The schema lists legal fields for each record. Set unused fields to zero. Time passed to `step` is monotonic
microseconds, split into low and high unsigned words. The reference runner validates the whole event batch before
claiming any slots. A negative result ends the instance. This slice can emit one action for each accepted ATTACH,
so it consumes the whole batch in one call.

The native replay uses generated Go constants to write configuration and an ATTACH record. The C runner reads
them using the generated C constants and returns a header request. The Go replay checks all action fields and
the requested byte count.

The HELLO replay submits metadata-read completions for the outstanding connection slot, generation and operation.
The core accepts the exact requested length and rejects overlapping metadata ranges. Its first read is the 12-byte
wire header. A valid HELLO header requests the 8-byte body. A valid version 0.1 body requests the next wire header.
A malformed HELLO yields an abort action for that connection. An invalid ABI completion ends the instance with a
batch error.

After HELLO the core accepts DECLARE frames and one READY. Each DECLARE header requests its bounded body.
The core records the credit limits and case-sensitive channel name by remote receive ID. Invalid limits,
names, duplicate IDs or duplicate names abort that connection. READY emits the remote manifest completion
signal. Connection readiness also requires issuing local READY.
Incoming DATA uses the receiver's local channel ID. Incoming CREDIT uses the
peer's declared ID for the matching channel name, which the core maps to its
local channel.

Local configuration starts with the connection slot limit and declaration count as ABI words.
Each declaration has its channel ID, byte window, slot window, message limit and name byte length,
then the unpadded ASCII name. The core validates the entire configuration before it accepts an ATTACH.

ATTACH emits the initial header read and the local HELLO write. A write action carries the remaining
wire bytes of one frame. The host reports a positive completion count with the action's operation ID.
The core resumes any partial write before it issues the next DECLARE or READY. It emits peer readiness
once, after local READY is issued and remote READY is received. An outstanding completion of the local
READY write does not delay the readiness action.

At peer readiness the core matches the declared channel names. The DATA replay uses different receive IDs
for the same name. For a single FIRST-and-LAST frame, the core reads the common header, four-byte FIRST
prefix and bounded part length table through metadata actions. It checks the destination, frame length,
part count, payload total and local message limit before it issues the payload action. The host allocates
the requested span and reads the application bytes outside ABI memory. An all-empty message requests zero bytes.
The host reports payload completion using the pending operation and a generation-checked buffer handle.
The resulting delivery contains that handle, the total byte count and the ordered part lengths. The core
keeps at most one application-held delivery per channel. It can continue reading other channels while a
delivery is held. If the next DATA header starts another message on a channel with a held delivery, the
core retains that bounded header and waits for that channel's release before reading its body. Release
consumes the delivery operation once, emits the matching buffer release and returns that channel's credit.
After peer closure, each held delivery remains readable until its own release; the aggregate receive
reservation remains held until every delivery on the connection is released.

A transport-closed event confirms that the host has settled its stream operations. The host discards
buffers for canceled payload reads. A completed delivery remains readable after peer loss and can be
released by its original operation. Release after closure returns the buffer without scheduling a read.

The host reports EOF, truncation, read error, write error or cancellation after it settles the generation's
stream operations. The `transport_closed` event rejects protocol and timeout reasons because the core reports
those results after it aborts a stream. If EOF interrupts negotiation or a payload, the core reports
truncation. If the host observes only part of a common header before EOF, it reports truncation explicitly.
The connection slot can be attached again with a strictly greater generation once closure is confirmed and
its delivery is released. The core discards I/O completions tagged with a retired generation.

Configuration includes a positive negotiation timeout in microseconds. ATTACH publishes an absolute deadline
as a low and high word using the time supplied to `step`. The host's timer event names the slot and generation.
Expiry at or after that deadline requests abort. It keeps the slot occupied until the host confirms closure.
Readiness, abort and closure retire the timer. Its later callback produces no action. Early expiry on a live
negotiation is an ABI error.

Configuration sets separate aggregate receive limits for payload bytes, message slots and metadata bytes.
Each limit uses low and high words. Before ATTACH can emit negotiation I/O, the core reserves all local
advertised byte and slot windows for that peer and one bounded metadata descriptor per advertised slot.
A peer that would exceed any limit gets an attach-refused action. The core returns a peer's reservation
after confirmed closure and any application-held delivery release.

After readiness, releasing a delivery also queues one CREDIT delta on the receiver's local channel ID. The
delta returns the exact payload bytes and one slot, including a zero-byte message. The core serializes CREDIT
frames through the same single ordered writer used for negotiation and resumes partial writes by suffix.
Unreturned bytes and slots stay within the local channel windows. A credit returns to the receive budget only
after the complete CREDIT frame write is reported. A peer can spend that credit as soon as it has read the frame,
which may be before the host learns that its write finished. The host may keep reading during CREDIT output, but it
must hold the part-length completion of a FIRST frame that exceeds the channel's receive window until the CREDIT
write for that channel completes. It submits the write completion before the held one, or discards the held one
after settled write failure or close. Other completions need no hold. A host that holds all of them can deadlock
with a peer that does the same, because neither end then reads what the other is writing. A host that reads only
between writes also meets the ordering rule, but it can deadlock in the same way.

The reference core has a single-recipient outbound send gate with one active message and one waiting message per
connection. `submit_send` names one local channel, one generation-checked packed buffer and an ordered list of
one to 64 part lengths. The host validates the buffer range against its capacity. The core checks that the lengths
sum to the payload size, maps the local channel name to the peer's declared receive ID, and checks the peer's
message limit and byte/message credit. Rejected submissions retain caller ownership. Acceptance transfers one
host reference and reserves the full payload byte count and one message slot. The active message emits its first
`write_data_frame` action immediately. A waiting message emits only its accepted `send_result`. When it uses a
different channel, the core alternates its frames with the active message after each complete frame. Messages on one
channel remain ordered and do not interleave. The serialized connection owner copies each frame action, submits
`send_write_started`, then starts that frame's I/O before processing any queued read completion.

The action carries a 272-byte prefix area, padded after the actual DATA header and FIRST part table, followed by
the generation-checked buffer slice for that frame and its whole-frame cursor. FIRST carries every part length.
Continuations carry payload only. The core sets LAST only on the frame that completes the message. The host
writes the remaining prefix and buffer suffix in order. A positive partial-write completion produces a fresh
action and operation for the same frame suffix. A completed nonfinal frame produces the next continuation action.
The host keeps the packed message buffer pinned through every frame.

After LAST is locally written, the core moves the reserved credit to wire-outstanding credit, emits
`send_local_done` and releases the accepted buffer exactly once. That result reports local write settlement; it
does not acknowledge remote receipt or delivery. If the transport fails, the host first settles all I/O and then
reports closure. The core reports local failure and releases each accepted handle only after that event. A
successful active send emits its completion and release before starting the waiting send. A settled close emits
one failed completion and release for each accepted message. The action region holds up to five actions per input
event for this close case.
Cancellation before submission emits no action and retains caller ownership. Acceptance cannot be canceled by
retracting bytes; an explicit disconnect instead follows the settled-close path.

The core accepts inbound CREDIT by the peer's receive ID and maps it back to the matching local channel name.
It applies a returned byte-and-slot pair immediately when both values fit fully written outstanding DATA. A
pair that also depends on the active same-channel final LAST frame is held only while that write is active;
queued, unstarted messages never justify CREDIT. The host
may read at most the 12-byte header and its 8-byte CREDIT body while the frame is unresolved. It does not read a
second frame until the deferred pair is settled after full local write completion. A partial or accepted-but-
unstarted send cannot justify a CREDIT. Incorrect IDs, zero returned slots and over-returned credit abort the
connection.

This remains an internal reference-core gate. Its packed-buffer representation is narrower than a general
scatter/gather API, and its outbound queue holds at most two messages per connection. The repository includes
narrow Go and Node test adapters and a bounded loopback over a real TCP connection. Those adapters exercise both
DATA directions, but they are not production transport packages and do not establish network interoperability
or fairness. The core has no public cancellation API.
The reference gate permits one waiting submission while it holds a deferred CREDIT pair for an in-flight final
frame. The pair must fit fully written outstanding credit plus the active final frame. The waiting send must fit
currently available credit. Queued, unstarted bytes never justify a returned pair.

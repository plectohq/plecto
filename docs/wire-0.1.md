# Plecto wire protocol 0.1

Wire version 0.1 is experimental. The host ABI revision and package release version are independent.
The design proposes host ABI revision 1. Plecto has no package release version yet.

## Frame header

Each direction is a sequence of frames over an ordered byte stream. All integers are unsigned and use
big-endian byte order. A 12-byte header precedes each body. There is no padding.

| Offset | Width | Field | Value |
| ---: | ---: | --- | --- |
| 0 | 2 | Magic | `0x504d` (ASCII `PM`) |
| 2 | 1 | Type | `1` HELLO, `2` DECLARE, `3` READY, `4` DATA, `5` CREDIT |
| 3 | 1 | Flags | Zero except for DATA |
| 4 | 4 | Channel ID | Zero for HELLO and READY. Otherwise 1 through 64. |
| 8 | 4 | Body length | Zero through 16,384 bytes, including metadata |

Readers handle arbitrary splits and consecutive frames. Check the header and bound the body length before
allocation. Invalid types, flags, phases, channel IDs, lengths or credit fail the connection. Discard incomplete
messages and reclaim their reservations. Never search for a new magic value after an error. EOF during negotiation,
a frame or a message is truncation. Clean EOF at a ready frame boundary closes both directions.

## Negotiation

Each endpoint sends HELLO, zero or more DECLARE frames and one READY in that order. Read concurrently. A sender may
issue DATA and CREDIT after it hands local READY to the ordered writer and receives remote READY. A receiver can
process the remote READY and the next frame from the same read without waiting for the local write completion.

| Type | Body |
| --- | --- |
| HELLO | Major `u16 = 0`, minor `u16 = 1`, reserved `u32 = 0`. Require an exact version match. |
| DECLARE | Receive byte window `u32`, receive message window `u32`, maximum message bytes `u32`, then name bytes. |
| READY | Empty. |
| DATA | See DATA below. |
| CREDIT | Returned bytes `u32` and returned message slots `u32`. |

The declaring endpoint sets the DECLARE channel ID. IDs and names are unique within each direction. A name is
1 to 128 bytes of ASCII letters, digits, period, underscore, slash or hyphen. Windows and maximum message size
are positive. The byte window is at most 64 MiB and the message window is at most 4,096 slots. The maximum
message size is at most 16 MiB and cannot exceed the byte window. The byte limits count payload only.

Match declarations by case-sensitive name. Unmatched declarations are legal, but DATA or CREDIT on an unmatched
channel fails the connection. DATA uses the recipient's receive ID. CREDIT uses the sender's own receive ID.
For example, if Alice declares control as 7 and Bob declares it as 3, Alice sends DATA on 3, and Bob returns
CREDIT on 3. Bob sends DATA on 7 in the opposite direction.

## DATA

Flag bit 0 marks FIRST. Bit 1 marks LAST. All other bits are reserved.

A FIRST frame body begins with part count `u16`, reserved `u16 = 0` and one `u32` length per part. Require 1 to
64 parts and sum lengths with wide arithmetic. The body after this table and every continuation body contain
consecutive payload bytes. A part can span frames. Preserve all part boundaries and empty parts.

Each channel and direction can assemble one message at a time. A continuation requires a pending FIRST.
Reject a second FIRST during assembly. Channels can interleave frames, but a writer finishes each frame before
starting the next. Require each fragment to carry at least one payload byte, except that an all-empty message
uses one FIRST-and-LAST frame. Reject overrun, early LAST and reaching the declared total without LAST. Deliver
only after LAST. Apply a per-channel assembly deadline to incomplete messages.

## Credit

Each declaration grants the initial send credit. Before issuing or accepting FIRST, reserve the entire payload
byte count and one slot. A continuation spends no additional credit. On the receiving side the reservation lasts
through reassembly, queuing and application ownership. Release returns the exact payload bytes and one slot, even
for a zero-byte message. CREDIT can aggregate releases and must return at least one slot. Both deltas must fit
their outstanding counters. Credit does not acknowledge individual messages. Send pending CREDIT promptly.

Account for each connection's receive windows and metadata before admitting it. The wire format provides no
authentication. Peer authorization belongs to the host.

## Scheduling and limits outside the frame codec

Keep a bounded control queue independent of DATA capacity. Coalesce pending credit updates by channel and send
them promptly even when the application is idle. Schedule writable DATA channels per peer with weighted deficit
round robin. Charge header, metadata and payload bytes to the channel's deficit. Skip credit-starved channels.
The design starts with a quantum of 16 KiB plus one frame header per weight unit, control weight 4 and preview
weight 1. Limit unsent bytes already handed to the transport. An ordered stream still carries earlier bytes
before later control frames.

The frame codec checks wire limits. A host also applies its configured node and connection limits, assembly
deadlines, ownership and transport lifecycle rules.

## Golden frames

The [seven fixture lines](../internal/wire/testdata/golden.hex) each contain one hex-encoded frame.
The first three are Bob's HELLO, control declaration and READY. Bob uses receive ID 3, a 1,024-byte window,
four slots and a 512-byte message limit. In the fourth line Alice sends two parts to Bob, ASCII `hi` and
an empty part. Both peers have exchanged READY and declared control. In the fifth line Bob returns two
bytes and one slot. The last two lines encode Alice's message in two fragments.

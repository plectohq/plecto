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

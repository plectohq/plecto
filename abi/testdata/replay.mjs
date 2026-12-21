// A replay runner for the generated core in V8. It speaks the same stdin and stdout protocol as replay.c, so the
// unchanged replay.go can drive it in place of the native build. Usage: node replay.mjs core.wasm
import { readFileSync, readSync, writeSync } from 'node:fs';

const wasmPath = process.argv[2];
if (!wasmPath) throw new Error('usage: replay.mjs core.wasm');
const module = await WebAssembly.compile(readFileSync(wasmPath));
if (WebAssembly.Module.imports(module).length !== 0) throw new Error('the core imports host functions');
const core = (await WebAssembly.instantiate(module)).exports;

const REGION = { config: 1, events: 2, input: 3, actions: 4, output: 5 };
const RECORD = 32;
const BATCH_SLOTS = 16;
const ACTIONS_PER_EVENT = 5;
const METADATA_OFFSET = 24;
const METADATA_BYTES = 28;
const region = (kind) => core.region(kind) >>> 0;
const capacity = (kind) => core.capacity(kind) >>> 0;
const memory = () => new Uint8Array(core.memory.buffer);

function fail(message) {
  process.stderr.write(`${message}\n`);
  process.exit(1);
}

// Read exactly n bytes. A short result means the stream ended.
function readExact(n) {
  const out = Buffer.alloc(n);
  let got = 0;
  while (got < n) {
    let count;
    try {
      count = readSync(0, out, got, n - got, null);
    } catch (error) {
      if (error.code === 'EAGAIN') continue;
      if (error.code === 'EOF') break;
      throw error;
    }
    if (count === 0) break;
    got += count;
  }
  return out.subarray(0, got);
}

function writeAll(bytes) {
  for (let done = 0; done < bytes.length;) {
    try {
      done += writeSync(1, bytes, done, bytes.length - done);
    } catch (error) {
      if (error.code !== 'EAGAIN') throw error;
    }
  }
}

function status(value) {
  const raw = Buffer.alloc(4);
  raw.writeInt32LE(value);
  writeAll(raw);
}

const sizeWord = readExact(4);
if (sizeWord.length !== 4) process.exit(1);
const configBytes = sizeWord.readUInt32LE();
if (core.abi_version() !== 1 || configBytes > capacity(REGION.config)) fail('runner could not initialize');
const config = readExact(configBytes);
if (config.length !== configBytes) fail('runner could not initialize');
memory().set(config, region(REGION.config));
const initialized = core.init(configBytes);
if (initialized !== 0) {
  status(initialized);
  process.exit(0);
}

let now = 0n;
for (;;) {
  const batch = readExact(16);
  if (batch.length === 0) process.exit(0);
  if (batch.length !== 16) process.exit(1);
  const supplied = (BigInt(batch.readUInt32LE(4)) << 32n) | BigInt(batch.readUInt32LE(0));
  now = supplied === 0n ? now + 1n : supplied;
  const count = batch.readUInt32LE(8);
  const size = batch.readUInt32LE(12);
  if (count > BATCH_SLOTS || size > capacity(REGION.input)) fail('runner rejected an event');
  const events = readExact(count * RECORD);
  const metadata = readExact(size);
  if (events.length !== count * RECORD || metadata.length !== size) fail('runner rejected an event');
  memory().set(events, region(REGION.events));
  memory().set(metadata, region(REGION.input));

  const result = core.step(count, size, Number(BigInt.asIntN(32, now)), Number(BigInt.asIntN(32, now >> 32n)));
  status(result);
  if (result < 0) process.exit(0);
  if (result > count * ACTIONS_PER_EVENT || core.pending() !== 0) process.exit(1);

  const out = [];
  const mem = memory();
  const outputCapacity = capacity(REGION.output);
  for (let i = 0; i < result; i++) {
    const at = region(REGION.actions) + i * RECORD;
    const record = Buffer.from(mem.subarray(at, at + RECORD));
    const offset = record.readUInt32LE(METADATA_OFFSET);
    const length = record.readUInt32LE(METADATA_BYTES);
    if (offset > outputCapacity || length > outputCapacity - offset) fail('runner could not write an action');
    const from = region(REGION.output) + offset;
    out.push(record, Buffer.from(mem.subarray(from, from + length)));
  }
  writeAll(Buffer.concat(out));
}

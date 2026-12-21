import { readFile } from 'node:fs/promises';

const progress = [];
const fragmentedFirstPartBytes = 16_371;
const fragmentedPayloadBytes = fragmentedFirstPartBytes + 2;
function trace(message) {
  if (progress.length >= 64) return;
  progress.push(message);
  process.stderr.write(`${message}\n`);
}
process.on('uncaughtException', (error) => {
  process.stderr.write(`${error.message}\n${progress.join('\n')}\n`);
  process.exitCode = 1;
});

const A = {
  config: 1, events: 2, input: 3, actions: 4, output: 5,
  attach: 1, metadata: 2, writeComplete: 3, payloadComplete: 4,
  transportClosed: 5, deliveryReleased: 6, sendWriteStarted: 10, submitSend: 9,
  readHeader: 1, readHello: 2, abort: 3, readDeclaration: 4,
  remoteReady: 5, writeFrame: 6, peerReady: 7, readDataMetadata: 8,
  readPayload: 9, deliver: 10, releaseBuffer: 11, peerClosed: 12,
  negotiationDeadline: 13, attachRefused: 14, assemblyDeadline: 15,
  sendResult: 16, writeData: 17, sendLocalDone: 18,
};
const P = {
  record: 32, configSize: 44, declarationSize: 20,
  rKind: 0, rFlags: 4, rOp: 8, rSlot: 12, rGen: 16, rChannel: 20, rMetaOff: 24, rMetaLen: 28,
  connSlot: 0, connGen: 1, receiveBufferSlot: 2, receiveBufferGen: 1,
  firstBufferSlot: 0xffffffff, maxBufferSlots: 64,
  hello: 2, credit: 5, data: 4, first: 1, last: 2,
  sendBufferSlot: 63, sendBufferGeneration: 1, sendOperation: 901,
};

class CoreHost {
  constructor(exports, socket, fragmented, abortFirst) {
    this.core = exports;
    this.memory = new DataView(exports.memory.buffer);
    this.bytes = new Uint8Array(exports.memory.buffer);
    this.socket = socket;
    this.fragmented = fragmented;
    this.abortFirst = abortFirst;
    this.now = process.hrtime.bigint() / 1000n;
    this.buffers = new Map();
    this.frame = null;
    this.dataFrames = [];
    this.sentDataFrames = [];
    this.dataWireOperations = [];
    this.earlyCreditOperations = [];
    this.credits = [];
    this.receivedCredits = [];
    this.writtenCredits = 0;
    this.deliveries = [];
    this.releases = 0;
    this.ready = false;
    this.closed = false;
    this.finishing = false;
    this.rx = Buffer.alloc(0);
    this.generations = new Uint32Array(64);
    this.allocations = [];
    this.releaseHandles = [];
    this.sendReleaseHandles = [];
    this.sendAccepted = false;
    this.sendLocalDone = [];
    this.sendLifecycle = [];
    this.writeLifecycle = [];
    this.deferReadActions = 0;
    this.deferPendingEventDrain = 0;
    this.allowCreditBody = false;
    this.deferredReadActions = [];
    this.pendingEvents = [];
  }

  region(id) { return this.core.region(id) >>> 0; }

  queueLocalSend() {
    const parts = this.fragmented
      ? [Buffer.alloc(fragmentedFirstPartBytes, 0x61), Buffer.from('bc')]
      : [Buffer.from('up'), Buffer.alloc(0)];
    const payload = Buffer.concat(parts);
    this.buffers.set(`${P.sendBufferSlot}/${P.sendBufferGeneration}`, payload);
    const meta = Buffer.alloc(20 + parts.length * 4);
    meta.writeUInt32LE(P.sendBufferSlot, 0);
    meta.writeUInt32LE(P.sendBufferGeneration, 4);
    meta.writeUInt32LE(0, 8);
    meta.writeUInt32LE(payload.length, 12);
    meta.writeUInt32LE(parts.length, 16);
    parts.forEach((part, index) => meta.writeUInt32LE(part.length, 20 + index * 4));
    this.pendingEvents.push({ kind: A.submitSend, op: P.sendOperation, channel: 3, meta });
  }

  init() {
    const config = Buffer.alloc(P.configSize + P.declarationSize + 7);
    config.writeUInt32LE(1, 0);
    config.writeUInt32LE(1, 4);
    config.writeUInt32LE(5_000_000, 8);
    config.writeBigUInt64LE(1n << 20n, 12);
    config.writeBigUInt64LE(8n, 20);
    config.writeBigUInt64LE(4096n, 28);
    config.writeBigUInt64LE(5_000_000n, 36);
    const decl = P.configSize;
    const windowBytes = this.fragmented ? 20_000 : 4;
    config.writeUInt32LE(3, decl);
    config.writeUInt32LE(windowBytes, decl + 4);
    config.writeUInt32LE(1, decl + 8);
    config.writeUInt32LE(windowBytes, decl + 12);
    config.writeUInt32LE(7, decl + 16);
    config.write('control', decl + P.declarationSize, 'ascii');
    this.bytes.set(config, this.region(A.config));
    const status = this.core.init(config.length) | 0;
    if (status !== 0) throw new Error(`core init returned ${status}`);
  }

  async step(events) {
    if (!Array.isArray(events) || events.length < 1 || events.length > 16) throw new Error('invalid event batch size');
    const records = Buffer.alloc(events.length * P.record);
    const metadata = Buffer.concat(events.map((event) => event.meta ?? Buffer.alloc(0)));
    if (metadata.length > 288) throw new Error('event metadata exceeds ABI input region');
    let metaOffset = 0;
    events.forEach((event, index) => {
      const start = index * P.record;
      records.writeUInt32LE(event.kind, start + P.rKind);
      records.writeUInt32LE(event.op ?? 0, start + P.rOp);
      records.writeUInt32LE(P.connSlot, start + P.rSlot);
      records.writeUInt32LE(P.connGen, start + P.rGen);
      records.writeUInt32LE(event.channel ?? 0, start + P.rChannel);
      const bytes = event.meta?.length ?? 0;
      if (bytes) {
        records.writeUInt32LE(metaOffset, start + P.rMetaOff);
        records.writeUInt32LE(bytes, start + P.rMetaLen);
        metaOffset += bytes;
      }
    });
    this.bytes.set(records, this.region(A.events));
    this.bytes.set(metadata, this.region(A.input));
    const elapsed = process.hrtime.bigint() / 1000n;
    this.now = elapsed > this.now ? elapsed : this.now + 1n;
    const count = this.core.step(events.length, metadata.length,
      Number(this.now & 0xffffffffn), Number((this.now >> 32n) & 0xffffffffn)) | 0;
    if (count < 0) throw new Error(`core step returned ${count}`);
    if (count > events.length * 5 || this.core.pending() !== 0) throw new Error('core action batch is invalid or pending');
    if (this.core.memory.buffer.byteLength !== 2_359_296) throw new Error('core memory size changed');
    const actions = [];
    for (let i = 0; i < count; i += 1) {
      const start = this.region(A.actions) + i * P.record;
      const record = Buffer.from(this.bytes.subarray(start, start + P.record));
      const offset = record.readUInt32LE(P.rMetaOff);
      const length = record.readUInt32LE(P.rMetaLen);
      const outputStart = this.region(A.output);
      if (offset > 24_320 || length > 24_320 - offset) throw new Error('action metadata exceeds ABI output region');
      actions.push({
        kind: record.readUInt32LE(P.rKind), op: record.readUInt32LE(P.rOp),
        slot: record.readUInt32LE(P.rSlot), gen: record.readUInt32LE(P.rGen),
        channel: record.readUInt32LE(P.rChannel), record,
        meta: Buffer.from(this.bytes.subarray(outputStart + offset, outputStart + offset + length)),
      });
      trace(`step action kind=${record.readUInt32LE(P.rKind)} op=${record.readUInt32LE(P.rOp)} metadata=${length}`);
    }
    const deferredReadOperations = new Set();
    for (let index = 0; index < actions.length; index += 1) {
      const action = actions[index];
      if (action.kind !== A.writeData) continue;
      const read = actions.slice(index + 1).find((pending) => pending.kind === A.readHeader);
      if (!read || deferredReadOperations.has(read.op)) continue;
      deferredReadOperations.add(read.op);
      this.deferRead(read);
      this.writeLifecycle.push('read_deferred');
    }
    for (const action of actions) {
      if (this.closed) continue;
      if (action.kind === A.writeFrame || action.kind === A.writeData) await this.writeFrame(action);
    }
    for (let index = 0; index < actions.length; index += 1) {
      const action = actions[index];
      if (action.kind === A.writeFrame || action.kind === A.writeData) continue;
      if (deferredReadOperations.has(action.op)) {
        deferredReadOperations.delete(action.op);
        continue;
      }
      if (this.closed && ![A.sendResult, A.sendLocalDone, A.releaseBuffer].includes(action.kind)) continue;
      await this.action(action);
      if (action.kind !== A.deliver) continue;
      const submitQueued = this.pendingEvents.some((event) => event.kind === A.submitSend);
      const nextHeader = submitQueued
        ? actions.slice(index + 1).find((pending) => pending.kind === A.readHeader)
        : undefined;
      if (nextHeader) {
        deferredReadOperations.add(nextHeader.op);
        this.deferRead(nextHeader);
      }
      await this.serviceDeliveryRelease(action.op);
    }
    if (this.deferPendingEventDrain === 0) await this.servicePendingEvents();
  }

  deferRead(action) {
    if (this.deferredReadActions.some((pending) => pending.op === action.op)) return;
    this.deferredReadActions.push(action);
  }

  async serviceDeliveryRelease(operation) {
    const index = this.pendingEvents.findIndex((event) =>
      event.kind === A.deliveryReleased && event.op === operation);
    if (index < 0) throw new Error(`delivery ${operation} did not queue its release`);
    const [event] = this.pendingEvents.splice(index, 1);
    this.deferPendingEventDrain += 1;
    try {
      await this.step([event]);
    } finally {
      this.deferPendingEventDrain -= 1;
    }
  }

  async servicePendingEvents() {
    while (this.pendingEvents.length) {
      const event = this.pendingEvents.shift();
      if (this.closed && event.kind !== A.deliveryReleased) continue;
      await this.step([event]);
    }
  }

  async writeFrame(action) {
    let frame = action.meta;
    const isData = action.kind === A.writeData;
    if (isData) {
      if (frame.length < 296) throw new Error('short core DATA write');
      const slot = frame.readUInt32LE(272);
      const generation = frame.readUInt32LE(276);
      const offset = frame.readUInt32LE(280);
      const payloadBytes = frame.readUInt32LE(284);
      const operation = frame.readUInt32LE(292);
      const buffer = this.buffers.get(`${slot}/${generation}`);
      const prefixBytes = 12 + frame.readUInt32BE(8) - payloadBytes;
      if (operation !== P.sendOperation || !buffer || prefixBytes < 12 || prefixBytes > 272 ||
          offset + payloadBytes > buffer.length) throw new Error('invalid core DATA buffer reference');
      this.writeLifecycle.push('send_started');
      this.deferReadActions += 1;
      try { await this.step([{ kind: A.sendWriteStarted, op: operation }]); }
      catch (error) { this.deferReadActions -= 1; throw error; }
      frame = Buffer.concat([frame.subarray(0, prefixBytes), buffer.subarray(offset, offset + payloadBytes)]);
      this.sentDataFrames.push(Buffer.from(frame));
    }
    if (frame.length < 12) throw new Error('short core frame write');
    const isCredit = frame[2] === P.credit;
    if (isCredit) this.credits.push(Buffer.from(frame));
    if (isData && this.abortFirst && (frame[3] & P.first) !== 0 && (frame[3] & P.last) === 0) {
      await writeChunk(this.socket, frame.subarray(0, frame.length - 1));
      this.writeLifecycle.push('wire_truncated');
      this.deferReadActions -= 1;
      this.abortFirst = false;
      await new Promise((resolve) => this.socket.end(resolve));
      await this.step([{ kind: A.transportClosed, meta: u32(5) }]);
      return;
    }
    let chunkIndex = 0;
    const chunkLimits = this.fragmented ? [4_093, 3, 1] : [1, 3, 5];
    for (let offset = 0; offset < frame.length;) {
      const limit = chunkLimits[chunkIndex % chunkLimits.length];
      chunkIndex += 1;
      const end = Math.min(offset + limit, frame.length);
      try { await writeChunk(this.socket, frame.subarray(offset, end)); }
      catch (error) {
        if (isData) this.deferReadActions -= 1;
        throw error;
      }
      offset = end;
    }
    if (isData) {
      this.writeLifecycle.push('wire_written');
      this.dataWireOperations.push(action.op);
      this.deferReadActions -= 1;
      const finalDataFrame = (frame[3] & P.last) !== 0;
      if (finalDataFrame) await this.serviceEarlyCredit(action.op);
      this.writeLifecycle.push('write_complete_submitted');
      await this.step([{ kind: A.writeComplete, op: action.op, meta: u32(frame.length) }]);
      await this.serviceDeferredReads();
      return;
    }
    await this.step([{ kind: A.writeComplete, op: action.op, meta: u32(frame.length) }]);
    if (isCredit) {
      this.writtenCredits += 1;
      this.maybeFinishFragmented();
    }
  }

  async serviceDeferredReads() {
    while (this.deferredReadActions.length) {
      this.writeLifecycle.push('read_serviced');
      await this.action(this.deferredReadActions.shift());
    }
  }

  async serviceEarlyCredit(operation) {
    const action = this.deferredReadActions.shift();
    if (!action) return;
    if (action.kind !== A.readHeader) {
      this.deferredReadActions.unshift(action);
      return;
    }
    const header = await this.readExact(12);
    this.writeLifecycle.push('read_serviced');
    if (header[2] !== P.credit) {
      this.deferredReadActions.unshift({ ...action, header });
      return;
    }
    this.frame = Buffer.from(header);
    const receivedCreditCount = this.receivedCredits.length;
    this.deferReadActions += 1;
    this.allowCreditBody = true;
    try {
      await this.step([{ kind: A.metadata, op: action.op, meta: header }]);
      if (this.receivedCredits.length !== receivedCreditCount + 1) {
        throw new Error('early CREDIT header did not produce one complete CREDIT');
      }
      this.earlyCreditOperations.push(operation);
    } finally {
      this.allowCreditBody = false;
      this.deferReadActions -= 1;
    }
  }

  async action(action) {
    if (this.deferReadActions > 0 && [A.readHeader, A.readHello, A.readDeclaration, A.readDataMetadata].includes(action.kind)) {
      if (action.kind === A.readDataMetadata && this.allowCreditBody &&
          action.meta.length >= 4 && action.meta.readUInt32LE(0) === 8) {
        this.allowCreditBody = false;
      } else {
        this.deferRead(action);
        this.writeLifecycle.push('read_deferred');
        return;
      }
    }
    if ([A.readHeader, A.readHello, A.readDeclaration, A.readDataMetadata].includes(action.kind)) {
      const wanted = action.meta.readUInt32LE(0);
      let bytes;
      trace(`read start kind=${action.kind} op=${action.op} requested=${wanted}`);
      try { bytes = action.header ? Buffer.from(action.header) : await this.readExact(wanted); }
      catch (error) {
        if (error.message === 'unexpected EOF') {
          await this.step([{ kind: A.transportClosed, meta: u32(1) }]);
          return;
        }
        throw error;
      }
      trace(`read complete kind=${action.kind} op=${action.op} bytes=${bytes.length}`);
      if (action.kind === A.readHeader) {
        if (wanted !== 12) throw new Error(`header request was ${wanted} bytes`);
        this.frame = Buffer.from(bytes);
      } else {
        if (!this.frame) throw new Error('frame body arrived without a header');
        this.frame = Buffer.concat([this.frame, bytes]);
      }
      if (action.kind === A.readDataMetadata && this.frame.length >= 12 && this.frame[2] === P.credit) {
        this.receivedCredits.push(Buffer.from(this.frame));
        this.writeLifecycle.push('credit_received');
      }
      await this.step([{ kind: A.metadata, op: action.op, meta: bytes }]);
      return;
    }
    if (action.kind === A.readPayload) {
      if (action.meta.length < 20) throw new Error('short payload read action metadata');
      const capacity = action.meta.readUInt32LE(0);
      let slot = action.meta.readUInt32LE(4);
      let gen = action.meta.readUInt32LE(8);
      const offset = action.meta.readUInt32LE(12);
      const wanted = action.meta.readUInt32LE(16);
      if (capacity > 16 * 1024 * 1024 || offset + wanted > capacity) throw new Error('invalid bounded payload buffer request');
      const payload = await this.readExact(wanted);
      const first = slot === P.firstBufferSlot && gen === 0;
      if (first) ({ slot, gen } = this.allocateBuffer(capacity));
      const key = `${slot}/${gen}`;
      const item = this.buffers.get(key);
      if (!item || item.length !== capacity) throw new Error('payload request names an unknown buffer');
      payload.copy(item, offset);
      this.frame = Buffer.concat([this.frame, payload]);
      this.dataFrames.push(Buffer.from(this.frame));
      this.frame = null;
      const meta = Buffer.alloc(20);
      meta.writeUInt32LE(capacity, 0); meta.writeUInt32LE(slot, 4); meta.writeUInt32LE(gen, 8);
      meta.writeUInt32LE(offset, 12); meta.writeUInt32LE(wanted, 16);
      if (first) this.allocations.push({ slot, generation: gen, capacity });
      await this.step([{ kind: A.payloadComplete, op: action.op, meta }]);
      return;
    }
    if (action.kind === A.peerReady) {
      this.ready = true;
      if (!this.abortFirst) this.queueLocalSend();
      return;
    }
    if (action.kind === A.deliver) {
      if (action.meta.length < 16) throw new Error('short delivery metadata');
      const payloadBytes = action.meta.readUInt32LE(8);
      const partCount = action.meta.readUInt32LE(12);
      if (partCount < 1 || partCount > 64 || action.meta.length < 16 + partCount * 4) {
        throw new Error('invalid delivery part metadata');
      }
      const lengths = [];
      for (let i = 0; i < partCount; i += 1) lengths.push(action.meta.readUInt32LE(16 + i * 4));
      const slot = action.meta.readUInt32LE(0);
      const gen = action.meta.readUInt32LE(4);
      const buffer = this.buffers.get(`${slot}/${gen}`);
      if (!buffer || (this.fragmented ? payloadBytes !== fragmentedPayloadBytes : payloadBytes !== 2 && payloadBytes !== 3)) {
        throw new Error('unexpected delivery buffer or length');
      }
      const total = lengths.reduce((sum, length) => sum + length, 0);
      if (total !== payloadBytes) throw new Error('delivery part lengths do not equal payload size');
      const parts = [];
      let cursor = 0;
      for (const length of lengths) { parts.push(Buffer.from(buffer.subarray(cursor, cursor + length))); cursor += length; }
      this.deliveries.push({ channel: action.channel, parts: parts.map((part) => part.toString('utf8')) });
      this.pendingEvents.push({ kind: A.deliveryReleased, op: action.op });
      if (this.abortFirst) this.queueLocalSend();
      return;
    }
    if (action.kind === A.releaseBuffer) {
      if (action.meta.length < 8) throw new Error('short release metadata');
      const key = `${action.meta.readUInt32LE(0)}/${action.meta.readUInt32LE(4)}`;
      if (!this.buffers.delete(key)) throw new Error('duplicate or unknown release_buffer');
      const [slot, generation] = key.split('/').map(Number);
      if (slot === P.sendBufferSlot && generation === P.sendBufferGeneration) {
        this.sendReleaseHandles.push({ slot, generation });
        this.sendLifecycle.push('release');
      } else {
        this.releaseHandles.push({ slot, generation });
      }
      this.releases += 1;
      this.maybeFinishFragmented();
      return;
    }
    if (action.kind === A.sendLocalDone) {
      if (action.op !== P.sendOperation) throw new Error('Node local completion names an unexpected send');
      if (action.meta.length < 4) throw new Error('Node local completion omitted its result');
      this.sendLocalDone.push({ operation: action.op, result: action.meta.readUInt32LE(0) });
      this.sendLifecycle.push('local_done');
      this.maybeFinishFragmented();
      return;
    }
    if (action.kind === A.sendResult) {
      if (action.op !== P.sendOperation || action.meta.length < 4 || action.meta.readUInt32LE(0) !== 1) {
        throw new Error('Node outbound DATA was not accepted');
      }
      this.sendAccepted = true;
      return;
    }
    if ([A.remoteReady, A.negotiationDeadline, A.assemblyDeadline].includes(action.kind)) return;
    if ([A.abort, A.attachRefused].includes(action.kind)) throw new Error(`core aborted with action ${action.kind}`);
    if (action.kind === A.peerClosed) {
      this.deferredReadActions.length = 0;
      this.pendingEvents = this.pendingEvents.filter((event) => event.kind === A.deliveryReleased);
      this.closed = true;
      return;
    }
    throw new Error(`unsupported core action ${action.kind}`);
  }

  allocateBuffer(capacity) {
    for (let slot = 0; slot < P.maxBufferSlots; slot += 1) {
      const generation = this.generations[slot];
      if (generation === 0xffffffff || [...this.buffers.keys()].some((key) => key.startsWith(`${slot}/`))) continue;
      const next = generation + 1;
      this.generations[slot] = next;
      this.buffers.set(`${slot}/${next}`, Buffer.alloc(capacity));
      return { slot, gen: next };
    }
    throw new Error('payload buffer slots exhausted');
  }

  maybeFinishFragmented() {
    if (!this.fragmented || this.finishing || this.receivedCredits.length !== 1 ||
        this.writtenCredits !== 1 || this.sendLocalDone.length !== 1 ||
        this.sendReleaseHandles.length !== 1 || this.deliveries.length !== 1 ||
        this.sentDataFrames.length !== 2 || this.buffers.size !== 0) return;
    this.finishing = true;
    this.socket.end();
  }

  async run() {
    await this.step([{ kind: A.attach }]);
    while (!this.closed) await new Promise((resolve) => setTimeout(resolve, 1));
  }

  async readExact(size) {
    if (!Number.isSafeInteger(size) || size < 0 || size > 16 * 1024 * 1024) throw new Error(`invalid bounded read ${size}`);
    const result = Buffer.alloc(size);
    let chunkIndex = 0;
    const chunkLimits = this.fragmented ? [4_093, 3, 1] : [1, 3, 5];
    for (let offset = 0; offset < size;) {
      if (this.rx.length === 0) {
        const chunk = await new Promise((resolve, reject) => {
          const onData = (value) => { cleanup(); resolve(value); };
          const onEnd = () => { cleanup(); reject(new Error('unexpected EOF')); };
          const onError = (error) => { cleanup(); reject(error); };
          const cleanup = () => { this.socket.off('data', onData); this.socket.off('end', onEnd); this.socket.off('error', onError); };
          this.socket.once('data', onData); this.socket.once('end', onEnd); this.socket.once('error', onError);
          this.socket.resume();
        });
        this.rx = Buffer.from(chunk);
      }
      const limit = chunkLimits[chunkIndex % chunkLimits.length];
      chunkIndex += 1;
      const take = Math.min(limit, size - offset, this.rx.length);
      this.rx.copy(result, offset, 0, take);
      this.rx = this.rx.subarray(take);
      offset += take;
    }
    return result;
  }
}

function u32(value) { const bytes = Buffer.alloc(4); bytes.writeUInt32LE(value); return bytes; }

async function writeChunk(socket, chunk) {
  await new Promise((resolve, reject) => socket.write(chunk, (error) => error ? reject(error) : resolve()));
}

const wasmPath = process.argv[2];
if (!wasmPath) throw new Error('usage: node_peer.mjs core.wasm');
const bytes = await readFile(wasmPath);
const module = await WebAssembly.compile(bytes);
if (WebAssembly.Module.imports(module).length !== 0) throw new Error('Wasm core imports host functions');
const exports = (await WebAssembly.instantiate(module)).exports;
if (exports.abi_version() !== 1 || exports.memory.buffer.byteLength !== 2_359_296) {
  throw new Error('Wasm ABI revision or initial memory size mismatch');
}
const memoryBase = exports.region(1) - 16;
if (memoryBase !== 1072) throw new Error(`unexpected ABI linear-memory base ${memoryBase}`);
for (const [id, offset, capacity] of [
  [1, 16, 9508], [2, 9528, 512], [3, 10040, 288], [4, 10328, 2560], [5, 12888, 24320],
]) {
  if (exports.region(id) !== memoryBase + offset || exports.capacity(id) !== capacity ||
      memoryBase + offset + capacity > exports.memory.buffer.byteLength) {
    throw new Error(`Wasm region ${id} does not match ABI revision 1`);
  }
}
const server = await import('node:net').then(({ createServer }) => createServer());
let socket;
if (process.argv[3] === '--connect') {
  const host = process.argv[4];
  const port = Number(process.argv[5]);
  if (host !== '127.0.0.1' || !Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error('invalid bounded loopback target');
  }
  const { createConnection } = await import('node:net');
  socket = createConnection({ host, port });
  await new Promise((resolve, reject) => { socket.once('connect', resolve); socket.once('error', reject); });
} else {
  server.listen(0, '127.0.0.1');
  await new Promise((resolve, reject) => { server.once('listening', resolve); server.once('error', reject); });
  const address = server.address();
  process.stdout.write(`${JSON.stringify({ host: address.address, port: address.port })}\n`);
  socket = await new Promise((resolve, reject) => { server.once('connection', resolve); server.once('error', reject); });
  server.close();
}
socket.setNoDelay(true);
const host = new CoreHost(
  exports,
  socket,
  process.argv.includes('--fragmented'),
  process.argv.includes('--abort-first'),
);
host.init();
await host.run();
process.stdout.write(`${JSON.stringify({ deliveries: host.deliveries, credits: host.credits.map((frame) => frame.toString('base64')), receivedCredits: host.receivedCredits.map((frame) => frame.toString('base64')), releases: host.releases, allocations: host.allocations, releaseHandles: host.releaseHandles, dataFrames: host.dataFrames.map((frame) => frame.toString('base64')), sentDataFrames: host.sentDataFrames.map((frame) => frame.toString('base64')), dataWireOperations: host.dataWireOperations, earlyCreditOperations: host.earlyCreditOperations, sendAccepted: host.sendAccepted, sendLocalDone: host.sendLocalDone, sendReleaseHandles: host.sendReleaseHandles, sendLifecycle: host.sendLifecycle, writeLifecycle: host.writeLifecycle, liveBuffers: host.buffers.size })}\n`);

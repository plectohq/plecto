#include <stdint.h>

#include <abi_layout.h>

static uint8_t memory[PLECTO_ABI_MEMORY_SIZE];
enum phase { HELLO_HEADER, HELLO_BODY, MANIFEST_HEADER, DECLARATION_BODY, REMOTE_READY, ABORTED };

enum { MAX_CHANNELS = 64, MAX_NAME = 128, DECLARATION_FIELDS = 12, MAX_DECLARATION = DECLARATION_FIELDS + MAX_NAME };

struct declaration {
    uint32_t window_bytes;
    uint32_t window_messages;
    uint32_t message_bytes;
    uint8_t name_size;
    uint8_t name[MAX_NAME];
};

enum write_phase { WRITE_HELLO, WRITE_DECLARE, WRITE_READY, WRITE_DONE };

struct connection {
    uint32_t generation;
    uint32_t operation;
    uint32_t wanted;
    uint32_t declaring_channel;
    enum phase phase;
    struct declaration manifest[MAX_CHANNELS];
    uint32_t write_operation;
    uint32_t write_channel;
    uint32_t write_size;
    uint32_t write_offset;
    enum write_phase write_phase;
    uint8_t write_bytes[PLECTO_ABI_ACTION_WRITE_FRAME_MAX_PAYLOAD_BYTES];
    uint8_t ready_reported;
};

static struct connection connections[PLECTO_ABI_MAX_CONNECTIONS];
static struct declaration local_manifest[MAX_CHANNELS];
static uint32_t action_count;
static uint32_t last_operation;
static uint32_t connection_slots;
static uint64_t previous_time;
static enum { NEW, ACTIVE, FAILED } state;

static uint32_t read_u32(const uint8_t *p) {
    return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}

static void write_u32(uint8_t *p, uint32_t value) {
    p[0] = (uint8_t)value;
    p[1] = (uint8_t)(value >> 8);
    p[2] = (uint8_t)(value >> 16);
    p[3] = (uint8_t)(value >> 24);
}

uint32_t abi_version(void) {
    return PLECTO_ABI_REVISION;
}

static uint32_t region_offset(uint32_t kind) {
    switch (kind) {
    case PLECTO_ABI_REGION_CONFIG: return PLECTO_ABI_OFFSET_CONFIG;
    case PLECTO_ABI_REGION_EVENTS: return PLECTO_ABI_OFFSET_EVENTS;
    case PLECTO_ABI_REGION_INPUT_METADATA: return PLECTO_ABI_OFFSET_INPUT_METADATA;
    case PLECTO_ABI_REGION_ACTIONS: return PLECTO_ABI_OFFSET_ACTIONS;
    case PLECTO_ABI_REGION_OUTPUT_METADATA: return PLECTO_ABI_OFFSET_OUTPUT_METADATA;
    default: return 0;
    }
}

uint32_t region(uint32_t kind) {
    uint32_t offset = region_offset(kind);
#ifdef __wasm__
    if (offset != 0) {
        return (uint32_t)(uintptr_t)(memory + offset);
    }
#endif
    return offset;
}

#ifndef __wasm__
uint8_t *abi_native_memory(void) {
    return memory;
}
#endif

uint32_t capacity(uint32_t kind) {
    switch (kind) {
    case PLECTO_ABI_REGION_CONFIG: return PLECTO_ABI_CAPACITY_CONFIG;
    case PLECTO_ABI_REGION_EVENTS: return PLECTO_ABI_CAPACITY_EVENTS;
    case PLECTO_ABI_REGION_INPUT_METADATA: return PLECTO_ABI_CAPACITY_INPUT_METADATA;
    case PLECTO_ABI_REGION_ACTIONS: return PLECTO_ABI_CAPACITY_ACTIONS;
    case PLECTO_ABI_REGION_OUTPUT_METADATA: return PLECTO_ABI_CAPACITY_OUTPUT_METADATA;
    default: return 0;
    }
}

static int32_t fail(int32_t error) {
    state = FAILED;
    return error;
}

static const uint8_t *event_at(uint32_t index) {
    return memory + PLECTO_ABI_OFFSET_EVENTS + index * PLECTO_ABI_RECORD_SIZE;
}

static uint32_t record_word(const uint8_t *record, uint32_t offset) {
    return read_u32(record + offset);
}

static const uint8_t *input_bytes(const uint8_t *event) {
    return memory + PLECTO_ABI_OFFSET_INPUT_METADATA + record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
}

static int valid_read(const struct connection *conn, const uint8_t *event, uint32_t metadata_bytes) {
    if (conn->operation == 0 ||
        record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != conn->operation ||
        record_word(event, PLECTO_ABI_RECORD_GENERATION) != conn->generation) {
        return 0;
    }
    uint32_t size = record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES);
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    return size == conn->wanted && offset <= metadata_bytes && size <= metadata_bytes - offset;
}

static int valid_write(const struct connection *conn, const uint8_t *event, uint32_t metadata_bytes) {
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    if (conn->write_operation == 0 ||
        record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != conn->write_operation ||
        record_word(event, PLECTO_ABI_RECORD_GENERATION) != conn->generation ||
        record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != PLECTO_ABI_EVENT_WRITE_COMPLETE_SIZE ||
        offset > metadata_bytes || PLECTO_ABI_EVENT_WRITE_COMPLETE_SIZE > metadata_bytes - offset) {
        return 0;
    }
    uint32_t written = read_u32(input_bytes(event) + PLECTO_ABI_EVENT_WRITE_COMPLETE_WRITTEN_BYTES);
    return written != 0 && written <= conn->write_size - conn->write_offset;
}

static int overlaps_prior(uint32_t index, const uint8_t *event) {
    uint32_t start = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    uint32_t end = start + record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES);
    for (uint32_t prior = 0; prior < index; prior++) {
        const uint8_t *record = event_at(prior);
        uint32_t size = record_word(record, PLECTO_ABI_RECORD_METADATA_BYTES);
        uint32_t offset = record_word(record, PLECTO_ABI_RECORD_METADATA_OFFSET);
        if (size != 0 && start < offset + size && offset < end) {
            return 1;
        }
    }
    return 0;
}

static int valid_events(uint32_t count, uint32_t metadata_bytes) {
    _Static_assert(PLECTO_ABI_MAX_CONNECTIONS <= 64, "batch tracking uses one bit per connection");
    uint64_t seen_read = 0;
    uint64_t seen_write = 0;
    for (uint32_t i = 0; i < count; i++) {
        const uint8_t *event = event_at(i);
        uint32_t slot = record_word(event, PLECTO_ABI_RECORD_CONNECTION_SLOT);
        if (slot >= connection_slots || record_word(event, PLECTO_ABI_RECORD_FLAGS) != 0 ||
            record_word(event, PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID) != 0) {
            return 0;
        }
        uint64_t bit = (uint64_t)1 << slot;
        uint32_t kind = record_word(event, PLECTO_ABI_RECORD_KIND);
        uint64_t *seen = kind == PLECTO_ABI_EVENT_WRITE_COMPLETE ? &seen_write : &seen_read;
        if (*seen & bit) {
            return 0;
        }
        *seen |= bit;

        const struct connection *conn = &connections[slot];
        switch (kind) {
        case PLECTO_ABI_EVENT_ATTACH:
            if (conn->generation != 0 || record_word(event, PLECTO_ABI_RECORD_GENERATION) == 0 ||
                record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != 0 ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET) != 0 ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != PLECTO_ABI_EVENT_ATTACH_SIZE) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_METADATA_READ:
            if (!valid_read(conn, event, metadata_bytes) || overlaps_prior(i, event)) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_WRITE_COMPLETE:
            if (!valid_write(conn, event, metadata_bytes) || overlaps_prior(i, event)) {
                return 0;
            }
            break;
        default:
            return 0;
        }
    }
    return 1;
}

static void emit(uint32_t kind, uint32_t slot, uint32_t operation, const uint8_t *payload, uint32_t size) {
    uint32_t index = action_count++;
    uint8_t *action = memory + PLECTO_ABI_OFFSET_ACTIONS + index * PLECTO_ABI_RECORD_SIZE;
    uint32_t offset = size == 0 ? 0 : index * PLECTO_ABI_ACTION_WRITE_FRAME_MAX_PAYLOAD_BYTES;
    uint8_t *output = memory + PLECTO_ABI_OFFSET_OUTPUT_METADATA + offset;
    for (uint32_t i = 0; i < size; i++) {
        output[i] = payload[i];
    }

    write_u32(action + PLECTO_ABI_RECORD_KIND, kind);
    write_u32(action + PLECTO_ABI_RECORD_FLAGS, 0);
    write_u32(action + PLECTO_ABI_RECORD_OPERATION_ID, operation);
    write_u32(action + PLECTO_ABI_RECORD_CONNECTION_SLOT, slot);
    write_u32(action + PLECTO_ABI_RECORD_GENERATION, connections[slot].generation);
    write_u32(action + PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID, 0);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_OFFSET, offset);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_BYTES, size);
}

static void emit_read(uint32_t kind, uint32_t slot, uint32_t wanted) {
    struct connection *conn = &connections[slot];
    uint8_t payload[PLECTO_ABI_ACTION_READ_HEADER_SIZE];
    write_u32(payload + PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES, wanted);
    conn->wanted = wanted;
    conn->operation = ++last_operation;
    emit(kind, slot, conn->operation, payload, sizeof(payload));
}

static void maybe_ready(uint32_t slot) {
    struct connection *conn = &connections[slot];
    if (conn->phase == REMOTE_READY && conn->write_phase >= WRITE_READY && !conn->ready_reported) {
        conn->ready_reported = 1;
        emit(PLECTO_ABI_ACTION_PEER_READY, slot, 0, 0, 0);
    }
}

static uint32_t read_be32(const uint8_t *p) {
    return (uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 | (uint32_t)p[2] << 8 | (uint32_t)p[3];
}

static int allowed_name_byte(uint8_t c) {
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
           c == '.' || c == '_' || c == '/' || c == '-';
}

static int matching_name(const struct declaration *entry, const uint8_t *name, uint32_t size) {
    if (entry->name_size != size) {
        return 0;
    }
    for (uint32_t i = 0; i < size; i++) {
        if (entry->name[i] != name[i]) {
            return 0;
        }
    }
    return 1;
}

static int save_declaration(struct declaration *manifest, uint32_t channel, const uint8_t *name, uint32_t size,
                            uint32_t bytes, uint32_t slots, uint32_t message) {
    if (channel == 0 || channel > MAX_CHANNELS || manifest[channel - 1].name_size != 0 ||
        size == 0 || size > MAX_NAME || bytes == 0 || bytes > (64u << 20) ||
        slots == 0 || slots > 4096 || message == 0 || message > (16u << 20) || message > bytes) {
        return 0;
    }
    for (uint32_t i = 0; i < size; i++) {
        if (!allowed_name_byte(name[i])) {
            return 0;
        }
    }
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        if (matching_name(&manifest[i], name, size)) {
            return 0;
        }
    }

    struct declaration *entry = &manifest[channel - 1];
    entry->window_bytes = bytes;
    entry->window_messages = slots;
    entry->message_bytes = message;
    entry->name_size = (uint8_t)size;
    for (uint32_t i = 0; i < size; i++) {
        entry->name[i] = name[i];
    }
    return 1;
}

int32_t init(uint32_t config_bytes) {
    if (state != NEW) {
        return fail(PLECTO_ABI_ERROR_STATE);
    }
    if (config_bytes < PLECTO_ABI_CONFIG_SIZE || config_bytes > PLECTO_ABI_CAPACITY_CONFIG) {
        return fail(PLECTO_ABI_ERROR_CONFIG);
    }
    const uint8_t *config = memory + PLECTO_ABI_OFFSET_CONFIG;
    uint32_t slots = read_u32(config + PLECTO_ABI_CONFIG_CONNECTION_SLOTS);
    uint32_t count = read_u32(config + PLECTO_ABI_CONFIG_DECLARATION_COUNT);
    if (slots == 0 || slots > PLECTO_ABI_MAX_CONNECTIONS || count > MAX_CHANNELS) {
        return fail(PLECTO_ABI_ERROR_CONFIG);
    }
    uint32_t cursor = PLECTO_ABI_CONFIG_SIZE;
    for (uint32_t i = 0; i < count; i++) {
        if (config_bytes - cursor < PLECTO_ABI_CONFIG_DECLARATION_SIZE) {
            return fail(PLECTO_ABI_ERROR_CONFIG);
        }
        const uint8_t *entry = config + cursor;
        cursor += PLECTO_ABI_CONFIG_DECLARATION_SIZE;
        uint32_t size = read_u32(entry + PLECTO_ABI_CONFIG_DECLARATION_NAME_BYTES);
        if (size > config_bytes - cursor ||
            !save_declaration(local_manifest, read_u32(entry + PLECTO_ABI_CONFIG_DECLARATION_CHANNEL),
                              config + cursor, size, read_u32(entry + PLECTO_ABI_CONFIG_DECLARATION_WINDOW_BYTES),
                              read_u32(entry + PLECTO_ABI_CONFIG_DECLARATION_WINDOW_MESSAGES),
                              read_u32(entry + PLECTO_ABI_CONFIG_DECLARATION_MESSAGE_BYTES))) {
            return fail(PLECTO_ABI_ERROR_CONFIG);
        }
        cursor += size;
    }
    if (cursor != config_bytes) {
        return fail(PLECTO_ABI_ERROR_CONFIG);
    }
    connection_slots = slots;
    state = ACTIVE;
    return 0;
}

static void write_be32(uint8_t *p, uint32_t value) {
    p[0] = (uint8_t)(value >> 24);
    p[1] = (uint8_t)(value >> 16);
    p[2] = (uint8_t)(value >> 8);
    p[3] = (uint8_t)value;
}

static void build_write(struct connection *conn, uint32_t header, uint32_t channel, uint32_t payload_size) {
    write_be32(conn->write_bytes, header);
    write_be32(conn->write_bytes + 4, channel);
    write_be32(conn->write_bytes + 8, payload_size);
    conn->write_offset = 0;
    conn->write_size = PLECTO_ABI_WIRE_HEADER_BYTES + payload_size;
}

static void emit_write(uint32_t slot) {
    struct connection *conn = &connections[slot];
    conn->write_operation = ++last_operation;
    emit(PLECTO_ABI_ACTION_WRITE_FRAME, slot, conn->write_operation, conn->write_bytes + conn->write_offset,
         conn->write_size - conn->write_offset);
}

static void next_declaration(uint32_t slot) {
    struct connection *conn = &connections[slot];
    while (conn->write_channel < MAX_CHANNELS) {
        const struct declaration *entry = &local_manifest[conn->write_channel++];
        if (entry->name_size == 0) {
            continue;
        }
        conn->write_phase = WRITE_DECLARE;
        build_write(conn, 0x504d0200, conn->write_channel, DECLARATION_FIELDS + entry->name_size);
        uint8_t *body = conn->write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES;
        write_be32(body, entry->window_bytes);
        write_be32(body + 4, entry->window_messages);
        write_be32(body + 8, entry->message_bytes);
        for (uint32_t i = 0; i < entry->name_size; i++) {
            body[DECLARATION_FIELDS + i] = entry->name[i];
        }
        emit_write(slot);
        return;
    }
    conn->write_phase = WRITE_READY;
    build_write(conn, 0x504d0300, 0, 0);
    emit_write(slot);
    maybe_ready(slot);
}

static void complete_write(uint32_t slot, const uint8_t *payload) {
    struct connection *conn = &connections[slot];
    conn->write_operation = 0;
    conn->write_offset += read_u32(payload + PLECTO_ABI_EVENT_WRITE_COMPLETE_WRITTEN_BYTES);
    if (conn->phase == ABORTED) {
        return;
    }
    if (conn->write_offset != conn->write_size) {
        emit_write(slot);
    } else if (conn->write_phase == WRITE_READY) {
        conn->write_phase = WRITE_DONE;
    } else {
        next_declaration(slot);
    }
}

static int manifest_header(uint32_t slot, const uint8_t *header) {
    struct connection *conn = &connections[slot];
    uint32_t type = read_be32(header);
    uint32_t channel = read_be32(header + 4);
    uint32_t size = read_be32(header + 8);
    if (type == 0x504d0300 && channel == 0 && size == 0) {
        conn->phase = REMOTE_READY;
        conn->operation = 0;
        emit(PLECTO_ABI_ACTION_REMOTE_READY, slot, 0, 0, 0);
        maybe_ready(slot);
        return 1;
    }
    if (type != 0x504d0200 || channel == 0 || channel > MAX_CHANNELS ||
        size <= DECLARATION_FIELDS || size > MAX_DECLARATION || conn->manifest[channel - 1].name_size != 0) {
        return 0;
    }

    conn->declaring_channel = channel;
    conn->phase = DECLARATION_BODY;
    emit_read(PLECTO_ABI_ACTION_READ_DECLARATION, slot, size);
    return 1;
}

static void complete_read(uint32_t slot, const uint8_t *payload) {
    struct connection *conn = &connections[slot];
    switch (conn->phase) {
    case HELLO_HEADER:
        if (read_be32(payload) == 0x504d0100 && read_be32(payload + 4) == 0 && read_be32(payload + 8) == 8) {
            conn->phase = HELLO_BODY;
            emit_read(PLECTO_ABI_ACTION_READ_HELLO, slot, 8);
            return;
        }
        break;
    case HELLO_BODY:
        if (read_be32(payload) == 1 && read_be32(payload + 4) == 0) {
            conn->phase = MANIFEST_HEADER;
            emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
            return;
        }
        break;
    case MANIFEST_HEADER:
        if (manifest_header(slot, payload)) {
            return;
        }
        break;
    case DECLARATION_BODY:
        if (save_declaration(conn->manifest, conn->declaring_channel, payload + DECLARATION_FIELDS,
                             conn->wanted - DECLARATION_FIELDS,
                             read_be32(payload), read_be32(payload + 4), read_be32(payload + 8))) {
            conn->phase = MANIFEST_HEADER;
            emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
            return;
        }
        break;
    case REMOTE_READY:
    case ABORTED:
        break;
    }

    conn->phase = ABORTED;
    conn->operation = 0;
    emit(PLECTO_ABI_ACTION_ABORT_STREAM, slot, 0, 0, 0);
}

static void apply(uint32_t index) {
    const uint8_t *event = event_at(index);
    uint32_t slot = record_word(event, PLECTO_ABI_RECORD_CONNECTION_SLOT);
    if (record_word(event, PLECTO_ABI_RECORD_KIND) == PLECTO_ABI_EVENT_ATTACH) {
        connections[slot].generation = record_word(event, PLECTO_ABI_RECORD_GENERATION);
        connections[slot].phase = HELLO_HEADER;
        emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
        build_write(&connections[slot], 0x504d0100, 0, 8);
        write_be32(connections[slot].write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES, 1);
        write_be32(connections[slot].write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES + 4, 0);
        emit_write(slot);
    } else if (record_word(event, PLECTO_ABI_RECORD_KIND) == PLECTO_ABI_EVENT_WRITE_COMPLETE) {
        complete_write(slot, input_bytes(event));
    } else {
        complete_read(slot, input_bytes(event));
    }
}

_Static_assert(PLECTO_ABI_BATCH_SLOTS * PLECTO_ABI_ACTIONS_PER_EVENT *
               PLECTO_ABI_ACTION_WRITE_FRAME_MAX_PAYLOAD_BYTES <= PLECTO_ABI_CAPACITY_OUTPUT_METADATA,
               "there must be room for the worst case action batch");
_Static_assert(PLECTO_ABI_ACTIONS_PER_EVENT == 2, "attach and readiness can each emit two actions");
_Static_assert(PLECTO_ABI_WIRE_HEADER_BYTES + MAX_DECLARATION <= PLECTO_ABI_ACTION_WRITE_FRAME_MAX_PAYLOAD_BYTES,
               "a declaration must fit a frame write");
_Static_assert(PLECTO_ABI_ACTION_READ_HEADER_SIZE == PLECTO_ABI_ACTION_READ_HELLO_SIZE &&
               PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES == PLECTO_ABI_ACTION_READ_HELLO_WANTED_BYTES &&
               PLECTO_ABI_ACTION_READ_HEADER_SIZE == PLECTO_ABI_ACTION_READ_DECLARATION_SIZE &&
               PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES == PLECTO_ABI_ACTION_READ_DECLARATION_WANTED_BYTES,
               "metadata read actions share one layout");
_Static_assert(MAX_DECLARATION <= PLECTO_ABI_EVENT_METADATA_READ_MAX_PAYLOAD_BYTES &&
               MAX_DECLARATION <= PLECTO_ABI_CAPACITY_INPUT_METADATA,
               "metadata read must fit a declaration");

int32_t step(uint32_t event_count, uint32_t metadata_bytes, uint32_t now_lo, uint32_t now_hi) {
    if (state != ACTIVE) {
        return fail(PLECTO_ABI_ERROR_STATE);
    }
    uint64_t now = (uint64_t)now_hi << 32 | now_lo;
    if (event_count > PLECTO_ABI_BATCH_SLOTS || metadata_bytes > PLECTO_ABI_CAPACITY_INPUT_METADATA ||
        event_count * PLECTO_ABI_ACTIONS_PER_EVENT > UINT32_MAX - last_operation || now < previous_time ||
        !valid_events(event_count, metadata_bytes)) {
        return fail(PLECTO_ABI_ERROR_BATCH);
    }

    previous_time = now;
    action_count = 0;
    for (uint32_t index = 0; index < event_count; index++) {
        apply(index);
    }
    return (int32_t)action_count;
}

uint32_t pending(void) {
    return 0;
}

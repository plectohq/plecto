#include <stdint.h>

#include <abi_layout.h>

static uint8_t memory[PLECTO_ABI_MEMORY_SIZE];
enum phase { HELLO_HEADER, HELLO_BODY, NEXT_HEADER, ABORTED };

struct connection {
    uint32_t generation;
    uint32_t operation;
    enum phase phase;
};

static struct connection connections[PLECTO_ABI_MAX_CONNECTIONS];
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

int32_t init(uint32_t config_bytes) {
    if (state != NEW) {
        return fail(PLECTO_ABI_ERROR_STATE);
    }
    if (config_bytes != PLECTO_ABI_CONFIG_SIZE) {
        return fail(PLECTO_ABI_ERROR_CONFIG);
    }
    uint32_t slots = read_u32(memory + PLECTO_ABI_OFFSET_CONFIG + PLECTO_ABI_CONFIG_CONNECTION_SLOTS);
    if (slots == 0 || slots > PLECTO_ABI_MAX_CONNECTIONS) {
        return fail(PLECTO_ABI_ERROR_CONFIG);
    }
    connection_slots = slots;
    state = ACTIVE;
    return 0;
}

static const uint8_t *event_at(uint32_t index) {
    return memory + PLECTO_ABI_OFFSET_EVENTS + index * PLECTO_ABI_RECORD_SIZE;
}

static uint32_t record_word(const uint8_t *record, uint32_t offset) {
    return read_u32(record + offset);
}

static int valid_read(const struct connection *conn, const uint8_t *event, uint32_t metadata_bytes) {
    if (conn->operation == 0 ||
        record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != conn->operation ||
        record_word(event, PLECTO_ABI_RECORD_GENERATION) != conn->generation ||
        (conn->phase != HELLO_HEADER && conn->phase != HELLO_BODY)) {
        return 0;
    }
    uint32_t size = record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES);
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    uint32_t wanted = conn->phase == HELLO_HEADER ? PLECTO_ABI_WIRE_HEADER_BYTES : 8;
    return size == wanted && offset <= metadata_bytes && size <= metadata_bytes - offset;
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
    uint64_t seen = 0;
    for (uint32_t i = 0; i < count; i++) {
        const uint8_t *event = event_at(i);
        uint32_t slot = record_word(event, PLECTO_ABI_RECORD_CONNECTION_SLOT);
        if (slot >= connection_slots || record_word(event, PLECTO_ABI_RECORD_FLAGS) != 0 ||
            record_word(event, PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID) != 0) {
            return 0;
        }
        uint64_t bit = (uint64_t)1 << slot;
        if (seen & bit) {
            return 0;
        }
        seen |= bit;

        const struct connection *conn = &connections[slot];
        switch (record_word(event, PLECTO_ABI_RECORD_KIND)) {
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
        default:
            return 0;
        }
    }
    return 1;
}

static void emit(uint32_t index, uint32_t kind, uint32_t slot, uint32_t wanted) {
    struct connection *conn = &connections[slot];
    uint8_t *action = memory + PLECTO_ABI_OFFSET_ACTIONS + index * PLECTO_ABI_RECORD_SIZE;
    uint32_t size = 0;
    uint32_t offset = 0;
    conn->operation = 0;
    if (wanted != 0) {
        size = PLECTO_ABI_ACTION_READ_HEADER_SIZE;
        offset = index * size;
        conn->operation = ++last_operation;
        write_u32(memory + PLECTO_ABI_OFFSET_OUTPUT_METADATA + offset + PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES,
                  wanted);
    }

    write_u32(action + PLECTO_ABI_RECORD_KIND, kind);
    write_u32(action + PLECTO_ABI_RECORD_FLAGS, 0);
    write_u32(action + PLECTO_ABI_RECORD_OPERATION_ID, conn->operation);
    write_u32(action + PLECTO_ABI_RECORD_CONNECTION_SLOT, slot);
    write_u32(action + PLECTO_ABI_RECORD_GENERATION, conn->generation);
    write_u32(action + PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID, 0);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_OFFSET, offset);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_BYTES, size);
}

static uint32_t read_be32(const uint8_t *p) {
    return (uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 | (uint32_t)p[2] << 8 | (uint32_t)p[3];
}

static void complete_hello(uint32_t index, uint32_t slot, const uint8_t *payload) {
    struct connection *conn = &connections[slot];
    if (conn->phase == HELLO_HEADER) {
        if (read_be32(payload) == 0x504d0100 && read_be32(payload + 4) == 0 && read_be32(payload + 8) == 8) {
            conn->phase = HELLO_BODY;
            emit(index, PLECTO_ABI_ACTION_READ_HELLO, slot, 8);
            return;
        }
    } else if (read_be32(payload) == 1 && read_be32(payload + 4) == 0) {
        conn->phase = NEXT_HEADER;
        emit(index, PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
        return;
    }

    conn->phase = ABORTED;
    emit(index, PLECTO_ABI_ACTION_ABORT_STREAM, slot, 0);
}

static void apply(uint32_t index) {
    const uint8_t *event = event_at(index);
    uint32_t slot = record_word(event, PLECTO_ABI_RECORD_CONNECTION_SLOT);
    if (record_word(event, PLECTO_ABI_RECORD_KIND) == PLECTO_ABI_EVENT_ATTACH) {
        connections[slot].generation = record_word(event, PLECTO_ABI_RECORD_GENERATION);
        connections[slot].phase = HELLO_HEADER;
        emit(index, PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
        return;
    }
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    complete_hello(index, slot, memory + PLECTO_ABI_OFFSET_INPUT_METADATA + offset);
}

_Static_assert(PLECTO_ABI_BATCH_SLOTS * PLECTO_ABI_ACTION_READ_HEADER_SIZE <= PLECTO_ABI_CAPACITY_OUTPUT_METADATA,
               "there must be room for one header request per event");
_Static_assert(PLECTO_ABI_ACTION_READ_HEADER_SIZE == PLECTO_ABI_ACTION_READ_HELLO_SIZE &&
               PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES == PLECTO_ABI_ACTION_READ_HELLO_WANTED_BYTES,
               "metadata read actions share one layout");
_Static_assert(PLECTO_ABI_WIRE_HEADER_BYTES <= PLECTO_ABI_EVENT_METADATA_READ_MAX_PAYLOAD_BYTES,
               "metadata read must fit a wire header");

int32_t step(uint32_t event_count, uint32_t metadata_bytes, uint32_t now_lo, uint32_t now_hi) {
    if (state != ACTIVE) {
        return fail(PLECTO_ABI_ERROR_STATE);
    }
    uint64_t now = (uint64_t)now_hi << 32 | now_lo;
    if (event_count > PLECTO_ABI_BATCH_SLOTS || metadata_bytes > PLECTO_ABI_CAPACITY_INPUT_METADATA ||
        event_count > UINT32_MAX - last_operation || now < previous_time ||
        !valid_events(event_count, metadata_bytes)) {
        return fail(PLECTO_ABI_ERROR_BATCH);
    }

    previous_time = now;
    for (uint32_t index = 0; index < event_count; index++) {
        apply(index);
    }
    return (int32_t)event_count;
}

uint32_t pending(void) {
    return 0;
}

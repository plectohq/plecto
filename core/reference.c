#include <stdint.h>

#include <abi_layout.h>

static uint8_t memory[PLECTO_ABI_MEMORY_SIZE];
enum phase {
    HELLO_HEADER, HELLO_BODY, MANIFEST_HEADER, DECLARATION_BODY, REMOTE_READY,
    DATA_HEADER, DATA_PREFIX, DATA_LENGTHS, DATA_PAYLOAD, DATA_WAIT_DELIVERY, CREDIT_BODY, CREDIT_WAIT_WRITE,
    ABORTED, CLOSED
};

enum { MAX_CHANNELS = 64, MAX_NAME = 128, MAX_BUFFER_SLOTS = 64, DECLARATION_FIELDS = 12,
       MAX_DECLARATION = DECLARATION_FIELDS + MAX_NAME,
       MAX_DATA_BODY = 16384, MAX_PARTS = 64, MAX_ASSEMBLY_BYTES = 16u << 20, FIRST_BUFFER_SLOT = UINT32_MAX };

struct declaration {
    uint32_t window_bytes;
    uint32_t window_messages;
    uint32_t message_bytes;
    uint8_t name_size;
    uint8_t name[MAX_NAME];
};

struct assembly {
    uint32_t total_bytes;
    uint32_t received_bytes;
    uint32_t part_count;
    uint32_t part_lengths[MAX_PARTS];
    uint32_t buffer_slot;
    uint32_t buffer_generation;
    uint32_t delivery_operation;
    uint32_t timer_operation;
    uint64_t deadline;
    uint8_t active;
    uint8_t delivered;
};

struct outbound_message {
    uint32_t operation;
    uint32_t channel;
    uint32_t buffer_slot;
    uint32_t buffer_generation;
    uint32_t buffer_offset;
    uint32_t payload_bytes;
    uint32_t part_count;
    uint32_t part_lengths[MAX_PARTS];
    uint32_t frame_payload_offset;
    uint8_t active;
};

enum write_phase { WRITE_HELLO, WRITE_DECLARE, WRITE_READY, WRITE_CREDIT, WRITE_DATA, WRITE_DONE };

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
    uint64_t credit_pending_bytes[MAX_CHANNELS];
    uint64_t credit_pending_slots[MAX_CHANNELS];
    uint64_t receive_spent_bytes[MAX_CHANNELS];
    uint64_t receive_spent_slots[MAX_CHANNELS];
    uint64_t send_available_bytes[MAX_CHANNELS];
    uint64_t send_available_slots[MAX_CHANNELS];
    uint64_t send_reserved_bytes[MAX_CHANNELS];
    uint64_t send_reserved_slots[MAX_CHANNELS];
    uint64_t send_outstanding_bytes[MAX_CHANNELS];
    uint64_t send_outstanding_slots[MAX_CHANNELS];
    uint32_t send_operation;
    uint32_t send_channel;
    uint32_t send_buffer_slot;
    uint32_t send_buffer_generation;
    uint32_t send_buffer_offset;
    uint32_t send_payload_bytes;
    uint32_t send_part_count;
    uint32_t send_part_lengths[MAX_PARTS];
    uint32_t send_frame_payload_offset;
    uint32_t send_frame_payload_bytes;
    uint8_t send_started;
    struct outbound_message queued_send;
    uint8_t deferred_credit;
    uint32_t deferred_credit_channel;
    uint32_t deferred_credit_bytes;
    uint32_t deferred_credit_slots;
    uint32_t write_credit_channel;
    uint32_t write_credit_bytes;
    uint32_t write_credit_slots;
    uint8_t remote_ids[MAX_CHANNELS];
    uint32_t data_channel;
    uint32_t data_body;
    uint32_t data_flags;
    uint64_t data_started_at;
    uint32_t part_count;
    uint32_t part_lengths[MAX_PARTS];
    uint32_t frame_payload_bytes;
    uint32_t payload_offset;
    uint32_t payload_capacity;
    uint32_t payload_slot;
    uint32_t payload_generation;
    uint32_t payload_first;
    uint32_t payload_last;
    uint32_t payload_operation;
    uint32_t payload_size;
    uint8_t receive_reserved;
    uint64_t assembly_reserved_bytes;
    struct assembly assemblies[MAX_CHANNELS];
    uint8_t pending_data_header[PLECTO_ABI_WIRE_HEADER_BYTES];
    uint64_t negotiation_deadline;
    uint32_t abort_reason;
};

static struct connection connections[PLECTO_ABI_MAX_CONNECTIONS];
struct receive_budget {
    uint64_t payload;
    uint64_t slots;
    uint64_t metadata;
};

static struct declaration local_manifest[MAX_CHANNELS];
static struct receive_budget receive_limit;
static struct receive_budget receive_used;
static struct receive_budget peer_receive;
static uint32_t action_count;
static uint32_t last_operation;
static uint32_t connection_slots;
static uint32_t negotiation_timeout;
static uint64_t assembly_timeout;
static uint64_t previous_time;
static enum { NEW, ACTIVE, FAILED } state;

static void abort_stream(uint32_t slot, uint32_t reason);
static void start_credit_write(uint32_t slot);
static void complete_credit_read(uint32_t slot, const uint8_t *payload);
static void emit_write(uint32_t slot);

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
    if (conn->write_phase == WRITE_DATA && !conn->send_started) {
        return 0;
    }
    uint32_t written = read_u32(input_bytes(event) + PLECTO_ABI_EVENT_WRITE_COMPLETE_WRITTEN_BYTES);
    return written != 0 && written <= conn->write_size - conn->write_offset;
}

static int valid_payload(const struct connection *conn, const uint8_t *event, uint32_t metadata_bytes) {
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    if (conn->phase != DATA_PAYLOAD || conn->payload_operation == 0 ||
        record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != conn->payload_operation ||
        record_word(event, PLECTO_ABI_RECORD_GENERATION) != conn->generation ||
        record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_SIZE ||
        offset > metadata_bytes || PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_SIZE > metadata_bytes - offset) {
        return 0;
    }
    const uint8_t *payload = input_bytes(event);
    uint32_t slot = read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_BUFFER_SLOT);
    uint32_t generation = read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_BUFFER_GENERATION);
    if (read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_BUFFER_CAPACITY_BYTES) != conn->payload_capacity ||
        read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_BUFFER_OFFSET) != conn->payload_offset ||
        read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_WRITTEN_BYTES) != conn->payload_size ||
        generation == 0 || slot == FIRST_BUFFER_SLOT || slot >= MAX_BUFFER_SLOTS) {
        return 0;
    }
    return conn->payload_first ||
           (slot == conn->payload_slot && generation == conn->payload_generation);
}

static int valid_close(const struct connection *conn, const uint8_t *event, uint32_t metadata_bytes) {
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    if (conn->generation == 0 || conn->phase == CLOSED ||
        record_word(event, PLECTO_ABI_RECORD_GENERATION) != conn->generation ||
        record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != 0 ||
        record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != PLECTO_ABI_EVENT_TRANSPORT_CLOSED_SIZE ||
        offset > metadata_bytes || PLECTO_ABI_EVENT_TRANSPORT_CLOSED_SIZE > metadata_bytes - offset) {
        return 0;
    }
    uint32_t reason = read_u32(input_bytes(event) + PLECTO_ABI_EVENT_TRANSPORT_CLOSED_REASON);
    return reason >= PLECTO_ABI_CLOSE_EOF && reason <= PLECTO_ABI_CLOSE_CANCELED;
}

static int valid_submit_send(const struct connection *conn, const uint8_t *event, uint32_t metadata_bytes) {
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    if (conn->generation == 0 || record_word(event, PLECTO_ABI_RECORD_GENERATION) != conn->generation ||
        record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) == 0 || offset > metadata_bytes ||
        PLECTO_ABI_EVENT_SUBMIT_SEND_PART_COUNT + 4 > metadata_bytes - offset) {
        return 0;
    }
    const uint8_t *payload = input_bytes(event);
    uint32_t buffer_slot = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_BUFFER_SLOT);
    uint32_t buffer_generation = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_BUFFER_GENERATION);
    uint32_t buffer_offset = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_BUFFER_OFFSET);
    uint32_t payload_bytes = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PAYLOAD_BYTES);
    uint32_t part_count = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PART_COUNT);
    if (part_count == 0 || part_count > MAX_PARTS ||
        record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) !=
            PLECTO_ABI_EVENT_SUBMIT_SEND_PART_LENGTH_0 + part_count * 4 ||
        buffer_slot >= MAX_BUFFER_SLOTS || buffer_generation == 0 || payload_bytes > MAX_ASSEMBLY_BYTES ||
        buffer_offset > UINT32_MAX - payload_bytes) {
        return 0;
    }
    uint64_t total = 0;
    for (uint32_t i = 0; i < part_count; i++) {
        total += read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PART_LENGTH_0 + i * 4);
    }
    return total == payload_bytes;
}

static int valid_send_start(const struct connection *conn, const uint8_t *event) {
    return conn->send_operation != 0 && !conn->send_started && conn->phase != ABORTED && conn->phase != CLOSED &&
           conn->write_phase == WRITE_DATA && conn->write_operation != 0 &&
           record_word(event, PLECTO_ABI_RECORD_GENERATION) == conn->generation &&
           record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) == conn->send_operation &&
           record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET) == 0 &&
           record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) == 0;
}

static int stale_completion(const struct connection *conn, const uint8_t *event) {
    uint32_t kind = record_word(event, PLECTO_ABI_RECORD_KIND);
    uint32_t generation = record_word(event, PLECTO_ABI_RECORD_GENERATION);
    return (kind == PLECTO_ABI_EVENT_METADATA_READ || kind == PLECTO_ABI_EVENT_WRITE_COMPLETE ||
            kind == PLECTO_ABI_EVENT_PAYLOAD_COMPLETE) &&
           generation != 0 &&
           (generation < conn->generation ||
            ((conn->phase == CLOSED || conn->phase == ABORTED) && generation == conn->generation));
}

static int valid_stale_record(const uint8_t *event, uint32_t metadata_bytes) {
    uint32_t offset = record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET);
    uint32_t size = record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES);
    return record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != 0 && size != 0 &&
           offset <= metadata_bytes && size <= metadata_bytes - offset;
}

static int valid_signal(const struct connection *conn, const uint8_t *event, uint32_t operation) {
    return conn->generation != 0 && record_word(event, PLECTO_ABI_RECORD_GENERATION) == conn->generation &&
           record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) == operation &&
           record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) == 0 &&
           record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET) == 0;
}

static uint32_t delivery_count(const struct connection *conn) {
    uint32_t count = 0;
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        count += conn->assemblies[i].delivery_operation != 0;
    }
    return count;
}

static int has_delivery(const struct connection *conn, uint32_t operation) {
    if (operation == 0) {
        return 0;
    }
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        if (conn->assemblies[i].delivery_operation == operation) {
            return 1;
        }
    }
    return 0;
}

static struct assembly *delivery_by_operation(struct connection *conn, uint32_t operation) {
    if (operation == 0) {
        return 0;
    }
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        if (conn->assemblies[i].delivery_operation == operation) {
            return &conn->assemblies[i];
        }
    }
    return 0;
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

static int valid_events(uint32_t count, uint32_t metadata_bytes, uint64_t now) {
    _Static_assert(PLECTO_ABI_MAX_CONNECTIONS <= 64, "batch tracking uses one bit per connection");
    uint64_t seen_read = 0;
    uint64_t seen_write = 0;
    uint64_t seen_close = 0;
    uint64_t seen_current_expiry = 0;
    for (uint32_t i = 0; i < count; i++) {
        const uint8_t *event = event_at(i);
        uint32_t slot = record_word(event, PLECTO_ABI_RECORD_CONNECTION_SLOT);
        uint32_t kind = record_word(event, PLECTO_ABI_RECORD_KIND);
        uint32_t event_channel = record_word(event, PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID);
        if (slot >= connection_slots || record_word(event, PLECTO_ABI_RECORD_FLAGS) != 0 ||
            (kind != PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED && kind != PLECTO_ABI_EVENT_SUBMIT_SEND && event_channel != 0) ||
            (kind == PLECTO_ABI_EVENT_SUBMIT_SEND && (event_channel == 0 || event_channel > MAX_CHANNELS)) ||
            (kind == PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED && (event_channel == 0 || event_channel > MAX_CHANNELS))) {
            return 0;
        }
        uint64_t bit = (uint64_t)1 << slot;
        uint64_t *seen = kind == PLECTO_ABI_EVENT_WRITE_COMPLETE ? &seen_write : &seen_read;
        if (kind != PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED && (seen_current_expiry & bit)) {
            return 0;
        }
        if (kind != PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED && ((*seen | seen_close) & bit)) {
            return 0;
        }
        if (kind == PLECTO_ABI_EVENT_TRANSPORT_CLOSED) {
            if (seen_write & bit) {
                return 0;
            }
            seen_close |= bit;
        }
        if (kind != PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED) {
            *seen |= bit;
        }

        const struct connection *conn = &connections[slot];
        if (stale_completion(conn, event)) {
            if (!valid_stale_record(event, metadata_bytes) || overlaps_prior(i, event)) {
                return 0;
            }
            continue;
        }
        switch (kind) {
        case PLECTO_ABI_EVENT_ATTACH:
            if ((conn->generation != 0 && (conn->phase != CLOSED || delivery_count(conn) != 0)) ||
                record_word(event, PLECTO_ABI_RECORD_GENERATION) <= conn->generation ||
                now > UINT64_MAX - negotiation_timeout ||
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
        case PLECTO_ABI_EVENT_PAYLOAD_COMPLETE:
            if (!valid_payload(conn, event, metadata_bytes) || overlaps_prior(i, event)) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_SUBMIT_SEND:
            if (!valid_submit_send(conn, event, metadata_bytes) || overlaps_prior(i, event)) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_SEND_WRITE_STARTED:
            if (!valid_send_start(conn, event) ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET) != 0 ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != 0) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_DELIVERY_RELEASED:
            if (!has_delivery(conn, record_word(event, PLECTO_ABI_RECORD_OPERATION_ID)) ||
                !valid_signal(conn, event, record_word(event, PLECTO_ABI_RECORD_OPERATION_ID))) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_TRANSPORT_CLOSED:
            if (!valid_close(conn, event, metadata_bytes) || overlaps_prior(i, event)) {
                return 0;
            }
            break;
        case PLECTO_ABI_EVENT_NEGOTIATION_EXPIRED: {
            uint32_t generation = record_word(event, PLECTO_ABI_RECORD_GENERATION);
            if (generation == 0 || generation > conn->generation ||
                record_word(event, PLECTO_ABI_RECORD_OPERATION_ID) != 0 ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET) != 0 ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != 0 ||
                (generation == conn->generation && now < conn->negotiation_deadline)) {
                return 0;
            }
            break;
        }
        case PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED: {
            uint32_t channel = event_channel;
            uint32_t token = record_word(event, PLECTO_ABI_RECORD_OPERATION_ID);
            uint32_t generation = record_word(event, PLECTO_ABI_RECORD_GENERATION);
            if (record_word(event, PLECTO_ABI_RECORD_METADATA_BYTES) != 0 ||
                record_word(event, PLECTO_ABI_RECORD_METADATA_OFFSET) != 0 || token == 0 || generation == 0) {
                return 0;
            }
            if (generation > conn->generation) {
                return 0;
            }
            if (generation == conn->generation && conn->phase != CLOSED && conn->phase != ABORTED) {
                const struct assembly *assembly = &conn->assemblies[channel - 1];
                if (assembly->active && assembly->timer_operation == token && now < assembly->deadline) {
                    return 0;
                }
                if (assembly->active && assembly->timer_operation == token) {
                    if (seen_read & bit || seen_write & bit || seen_close & bit || seen_current_expiry & bit) {
                        return 0;
                    }
                    seen_current_expiry |= bit;
                }
            }
            break;
        }
        default:
            return 0;
        }
    }
    return 1;
}

static void emit(uint32_t kind, uint32_t slot, uint32_t operation, uint32_t channel, const uint8_t *payload, uint32_t size) {
    uint32_t index = action_count++;
    uint8_t *action = memory + PLECTO_ABI_OFFSET_ACTIONS + index * PLECTO_ABI_RECORD_SIZE;
    uint32_t offset = size == 0 ? 0 : index * PLECTO_ABI_ACTION_METADATA_STRIDE;
    uint8_t *output = memory + PLECTO_ABI_OFFSET_OUTPUT_METADATA + offset;
    for (uint32_t i = 0; i < size; i++) {
        output[i] = payload[i];
    }

    write_u32(action + PLECTO_ABI_RECORD_KIND, kind);
    write_u32(action + PLECTO_ABI_RECORD_FLAGS, 0);
    write_u32(action + PLECTO_ABI_RECORD_OPERATION_ID, operation);
    write_u32(action + PLECTO_ABI_RECORD_CONNECTION_SLOT, slot);
    write_u32(action + PLECTO_ABI_RECORD_GENERATION, connections[slot].generation);
    write_u32(action + PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID, channel);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_OFFSET, offset);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_BYTES, size);
}

static void emit_read(uint32_t kind, uint32_t slot, uint32_t wanted) {
    struct connection *conn = &connections[slot];
    uint8_t payload[PLECTO_ABI_ACTION_READ_HEADER_SIZE];
    write_u32(payload + PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES, wanted);
    conn->wanted = wanted;
    conn->operation = ++last_operation;
    emit(kind, slot, conn->operation, 0, payload, sizeof(payload));
}

static int matching_name(const struct declaration *entry, const uint8_t *name, uint32_t size);

static void maybe_ready(uint32_t slot) {
    struct connection *conn = &connections[slot];
    if (conn->phase != REMOTE_READY || conn->write_phase < WRITE_READY) {
        return;
    }

    for (uint32_t local = 0; local < MAX_CHANNELS; local++) {
        const struct declaration *entry = &local_manifest[local];
        if (entry->name_size == 0) {
            continue;
        }
        for (uint32_t remote = 0; remote < MAX_CHANNELS; remote++) {
            if (matching_name(&conn->manifest[remote], entry->name, entry->name_size)) {
                conn->remote_ids[local] = (uint8_t)(remote + 1);
                conn->send_available_bytes[local] = conn->manifest[remote].window_bytes;
                conn->send_available_slots[local] = conn->manifest[remote].window_messages;
                break;
            }
        }
    }
    conn->phase = DATA_HEADER;
    conn->negotiation_deadline = 0;
    emit(PLECTO_ABI_ACTION_PEER_READY, slot, 0, 0, 0, 0);
    emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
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

static uint64_t config_wide(const uint8_t *config, uint32_t lo, uint32_t hi) {
    return (uint64_t)read_u32(config + hi) << 32 | read_u32(config + lo);
}

static int reserve_receive(struct connection *conn) {
    if (peer_receive.payload > receive_limit.payload - receive_used.payload ||
        peer_receive.slots > receive_limit.slots - receive_used.slots ||
        peer_receive.metadata > receive_limit.metadata - receive_used.metadata) {
        return 0;
    }
    receive_used.payload += peer_receive.payload;
    receive_used.slots += peer_receive.slots;
    receive_used.metadata += peer_receive.metadata;
    conn->receive_reserved = 1;
    return 1;
}

static void release_receive(struct connection *conn) {
    if (conn->receive_reserved && conn->phase == CLOSED && delivery_count(conn) == 0) {
        receive_used.payload -= peer_receive.payload;
        receive_used.slots -= peer_receive.slots;
        receive_used.metadata -= peer_receive.metadata;
        conn->receive_reserved = 0;
    }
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
    uint32_t timeout = read_u32(config + PLECTO_ABI_CONFIG_NEGOTIATION_TIMEOUT_MICROS);
    assembly_timeout = config_wide(config, PLECTO_ABI_CONFIG_ASSEMBLY_TIMEOUT_MICROS_LOW,
                                   PLECTO_ABI_CONFIG_ASSEMBLY_TIMEOUT_MICROS_HIGH);
    if (slots == 0 || slots > PLECTO_ABI_MAX_CONNECTIONS || count > MAX_CHANNELS || timeout == 0 ||
        assembly_timeout == 0) {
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
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        peer_receive.payload += local_manifest[i].window_bytes;
        peer_receive.slots += local_manifest[i].window_messages;
    }
    peer_receive.metadata = peer_receive.slots * PLECTO_ABI_ACTION_DELIVER_MAX_PAYLOAD_BYTES;
    receive_limit.payload = config_wide(config, PLECTO_ABI_CONFIG_RECEIVE_PAYLOAD_LOW,
                                       PLECTO_ABI_CONFIG_RECEIVE_PAYLOAD_HIGH);
    receive_limit.slots = config_wide(config, PLECTO_ABI_CONFIG_RECEIVE_SLOTS_LOW, PLECTO_ABI_CONFIG_RECEIVE_SLOTS_HIGH);
    receive_limit.metadata = config_wide(config, PLECTO_ABI_CONFIG_RECEIVE_METADATA_LOW,
                                        PLECTO_ABI_CONFIG_RECEIVE_METADATA_HIGH);
    connection_slots = slots;
    negotiation_timeout = timeout;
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

static uint32_t data_prefix_size(const struct connection *conn) {
    return PLECTO_ABI_WIRE_HEADER_BYTES +
           (conn->send_frame_payload_offset == 0 ? 4 + conn->send_part_count * 4 : 0);
}

static void prepare_data_frame(struct connection *conn) {
    uint32_t first_metadata = conn->send_frame_payload_offset == 0 ? 4 + conn->send_part_count * 4 : 0;
    uint32_t capacity = MAX_DATA_BODY - first_metadata;
    uint32_t remaining = conn->send_payload_bytes - conn->send_frame_payload_offset;
    conn->send_frame_payload_bytes = remaining < capacity ? remaining : capacity;
    conn->write_offset = 0;
    conn->write_size = data_prefix_size(conn) + conn->send_frame_payload_bytes;
}

static void emit_write(uint32_t slot) {
    struct connection *conn = &connections[slot];
    conn->write_operation = ++last_operation;
    if (conn->write_phase == WRITE_DATA) {
        uint8_t payload[PLECTO_ABI_ACTION_WRITE_DATA_FRAME_MAX_PAYLOAD_BYTES];
        for (uint32_t i = 0; i < sizeof(payload); i++) {
            payload[i] = 0;
        }
        uint32_t remote_id = conn->remote_ids[conn->send_channel - 1];
        uint32_t first = conn->send_frame_payload_offset == 0;
        uint32_t last = conn->send_frame_payload_offset + conn->send_frame_payload_bytes == conn->send_payload_bytes;
        uint32_t flags = (first ? 1u : 0u) | (last ? 2u : 0u);
        uint8_t *prefix = payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_WIRE_PREFIX_WORD_0;
        write_be32(prefix, 0x504d0400 | flags);
        write_be32(prefix + 4, remote_id);
        write_be32(prefix + 8, conn->write_size - PLECTO_ABI_WIRE_HEADER_BYTES);
        if (first) {
            write_be32(prefix + PLECTO_ABI_WIRE_HEADER_BYTES, conn->send_part_count << 16);
            for (uint32_t i = 0; i < conn->send_part_count; i++) {
                write_be32(prefix + PLECTO_ABI_WIRE_HEADER_BYTES + 4 + i * 4, conn->send_part_lengths[i]);
            }
        }
        write_u32(payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_BUFFER_SLOT, conn->send_buffer_slot);
        write_u32(payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_BUFFER_GENERATION, conn->send_buffer_generation);
        write_u32(payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_BUFFER_OFFSET,
                  conn->send_buffer_offset + conn->send_frame_payload_offset);
        write_u32(payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_PAYLOAD_BYTES, conn->send_frame_payload_bytes);
        write_u32(payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_FRAME_OFFSET, conn->write_offset);
        write_u32(payload + PLECTO_ABI_ACTION_WRITE_DATA_FRAME_SEND_OPERATION_ID, conn->send_operation);
        emit(PLECTO_ABI_ACTION_WRITE_DATA_FRAME, slot, conn->write_operation, conn->send_channel, payload,
             PLECTO_ABI_ACTION_WRITE_DATA_FRAME_MAX_PAYLOAD_BYTES);
        return;
    }
    emit(PLECTO_ABI_ACTION_WRITE_FRAME, slot, conn->write_operation, 0, conn->write_bytes + conn->write_offset,
         conn->write_size - conn->write_offset);
}

static void emit_send_result(uint32_t slot, uint32_t operation, uint32_t result, uint32_t reason) {
    uint8_t payload[PLECTO_ABI_ACTION_SEND_RESULT_SIZE];
    write_u32(payload + PLECTO_ABI_ACTION_SEND_RESULT_RESULT, result);
    write_u32(payload + PLECTO_ABI_ACTION_SEND_RESULT_REASON, reason);
    emit(PLECTO_ABI_ACTION_SEND_RESULT, slot, operation, 0, payload, sizeof(payload));
}

static void clear_send(struct connection *conn) {
    conn->send_operation = 0;
    conn->send_channel = 0;
    conn->send_buffer_slot = 0;
    conn->send_buffer_generation = 0;
    conn->send_buffer_offset = 0;
    conn->send_payload_bytes = 0;
    conn->send_part_count = 0;
    for (uint32_t i = 0; i < MAX_PARTS; i++) {
        conn->send_part_lengths[i] = 0;
    }
    conn->send_frame_payload_offset = 0;
    conn->send_frame_payload_bytes = 0;
    conn->send_started = 0;
}

static void promote_queued_send(uint32_t slot) {
    struct connection *conn = &connections[slot];
    struct outbound_message *queued = &conn->queued_send;
    conn->send_operation = queued->operation;
    conn->send_channel = queued->channel;
    conn->send_buffer_slot = queued->buffer_slot;
    conn->send_buffer_generation = queued->buffer_generation;
    conn->send_buffer_offset = queued->buffer_offset;
    conn->send_payload_bytes = queued->payload_bytes;
    conn->send_part_count = queued->part_count;
    for (uint32_t i = 0; i < queued->part_count; i++) {
        conn->send_part_lengths[i] = queued->part_lengths[i];
        queued->part_lengths[i] = 0;
    }
    queued->active = 0;
    queued->operation = 0;
    queued->channel = 0;
    queued->buffer_slot = 0;
    queued->buffer_generation = 0;
    queued->buffer_offset = 0;
    queued->payload_bytes = 0;
    queued->part_count = 0;
    conn->send_frame_payload_offset = queued->frame_payload_offset;
    queued->frame_payload_offset = 0;
    conn->send_frame_payload_bytes = 0;
    conn->send_started = 0;
    conn->write_phase = WRITE_DATA;
    prepare_data_frame(conn);
    emit_write(slot);
}

static void swap_u32(uint32_t *a, uint32_t *b) {
    uint32_t value = *a;
    *a = *b;
    *b = value;
}

/*
 * Between two DATA frames, trades the active message for a waiting one on another channel, so the two take
 * turns. Two messages of one channel never alternate: the wire allows one message in progress per channel.
 */
static void alternate_send(struct connection *conn) {
    struct outbound_message *queued = &conn->queued_send;
    if (!queued->active || queued->channel == conn->send_channel) {
        return;
    }
    swap_u32(&conn->send_operation, &queued->operation);
    swap_u32(&conn->send_channel, &queued->channel);
    swap_u32(&conn->send_buffer_slot, &queued->buffer_slot);
    swap_u32(&conn->send_buffer_generation, &queued->buffer_generation);
    swap_u32(&conn->send_buffer_offset, &queued->buffer_offset);
    swap_u32(&conn->send_payload_bytes, &queued->payload_bytes);
    swap_u32(&conn->send_part_count, &queued->part_count);
    swap_u32(&conn->send_frame_payload_offset, &queued->frame_payload_offset);
    for (uint32_t i = 0; i < MAX_PARTS; i++) {
        swap_u32(&conn->send_part_lengths[i], &queued->part_lengths[i]);
    }
}

static void release_queued_send(uint32_t slot, uint32_t result) {
    struct connection *conn = &connections[slot];
    struct outbound_message *queued = &conn->queued_send;
    if (!queued->active) {
        return;
    }
    uint8_t done[PLECTO_ABI_ACTION_SEND_LOCAL_DONE_SIZE];
    uint8_t release[PLECTO_ABI_ACTION_RELEASE_BUFFER_SIZE];
    write_u32(done + PLECTO_ABI_ACTION_SEND_LOCAL_DONE_RESULT, result);
    write_u32(release + PLECTO_ABI_ACTION_RELEASE_BUFFER_BUFFER_SLOT, queued->buffer_slot);
    write_u32(release + PLECTO_ABI_ACTION_RELEASE_BUFFER_BUFFER_GENERATION, queued->buffer_generation);
    emit(PLECTO_ABI_ACTION_SEND_LOCAL_DONE, slot, queued->operation, 0, done, sizeof(done));
    emit(PLECTO_ABI_ACTION_RELEASE_BUFFER, slot, queued->operation, queued->channel, release, sizeof(release));
    queued->active = 0;
    queued->operation = 0;
    queued->channel = 0;
    queued->buffer_slot = 0;
    queued->buffer_generation = 0;
    queued->buffer_offset = 0;
    queued->payload_bytes = 0;
    queued->frame_payload_offset = 0;
    for (uint32_t i = 0; i < queued->part_count; i++) {
        queued->part_lengths[i] = 0;
    }
    queued->part_count = 0;
}

static void release_send(uint32_t slot, uint32_t result) {
    struct connection *conn = &connections[slot];
    uint8_t done[PLECTO_ABI_ACTION_SEND_LOCAL_DONE_SIZE];
    uint8_t release[PLECTO_ABI_ACTION_RELEASE_BUFFER_SIZE];
    uint32_t operation = conn->send_operation;
    write_u32(done + PLECTO_ABI_ACTION_SEND_LOCAL_DONE_RESULT, result);
    write_u32(release + PLECTO_ABI_ACTION_RELEASE_BUFFER_BUFFER_SLOT, conn->send_buffer_slot);
    write_u32(release + PLECTO_ABI_ACTION_RELEASE_BUFFER_BUFFER_GENERATION, conn->send_buffer_generation);
    emit(PLECTO_ABI_ACTION_SEND_LOCAL_DONE, slot, operation, 0, done, sizeof(done));
    emit(PLECTO_ABI_ACTION_RELEASE_BUFFER, slot, operation, conn->send_channel, release, sizeof(release));
    clear_send(conn);
    if (result == 1 && conn->queued_send.active) {
        promote_queued_send(slot);
    }
}

static void start_credit_write(uint32_t slot) {
    struct connection *conn = &connections[slot];
    if (conn->phase == CLOSED || conn->phase == ABORTED || conn->write_phase != WRITE_DONE ||
        conn->write_operation != 0) {
        return;
    }
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        uint64_t bytes = conn->credit_pending_bytes[i];
        uint64_t slots = conn->credit_pending_slots[i];
        if (bytes == 0 && slots == 0) {
            continue;
        }
        const struct declaration *channel = &local_manifest[i];
        if (channel->name_size == 0 || bytes > UINT32_MAX || slots > UINT32_MAX || slots == 0 ||
            bytes > conn->receive_spent_bytes[i] || slots > conn->receive_spent_slots[i] ||
            conn->receive_spent_bytes[i] > channel->window_bytes ||
            conn->receive_spent_slots[i] > channel->window_messages) {
            abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
            return;
        }
        conn->credit_pending_bytes[i] = 0;
        conn->credit_pending_slots[i] = 0;
        conn->write_credit_channel = i + 1;
        conn->write_credit_bytes = (uint32_t)bytes;
        conn->write_credit_slots = (uint32_t)slots;
        conn->write_phase = WRITE_CREDIT;
        build_write(conn, 0x504d0500, i + 1, 8);
        write_be32(conn->write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES, (uint32_t)bytes);
        write_be32(conn->write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES + 4, (uint32_t)slots);
        emit_write(slot);
        return;
    }
}

static void submit_send(uint32_t slot, const uint8_t *event) {
    struct connection *conn = &connections[slot];
    uint32_t operation = record_word(event, PLECTO_ABI_RECORD_OPERATION_ID);
    uint32_t channel = record_word(event, PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID);
    const uint8_t *payload = input_bytes(event);
    uint32_t buffer_slot = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_BUFFER_SLOT);
    uint32_t buffer_generation = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_BUFFER_GENERATION);
    uint32_t buffer_offset = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_BUFFER_OFFSET);
    uint32_t payload_bytes = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PAYLOAD_BYTES);
    uint32_t part_count = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PART_COUNT);
    uint32_t reason = 0;
    if (conn->phase == ABORTED || conn->phase == CLOSED || conn->negotiation_deadline != 0) {
        reason = 1;
    } else if (channel == 0 || channel > MAX_CHANNELS || local_manifest[channel - 1].name_size == 0 ||
               conn->remote_ids[channel - 1] == 0) {
        reason = 3;
    } else {
        uint32_t remote = conn->remote_ids[channel - 1] - 1;
        const struct declaration *target = &conn->manifest[remote];
        if (payload_bytes > target->message_bytes) {
            reason = 4;
        } else if (conn->send_available_bytes[channel - 1] < payload_bytes ||
                   conn->send_available_slots[channel - 1] == 0) {
            reason = 6;
        } else if ((conn->send_operation != 0 && conn->queued_send.active) ||
                   (conn->send_operation == 0 &&
                    (conn->write_phase != WRITE_DONE || conn->write_operation != 0)) ||
                   operation == conn->send_operation ||
                   (conn->queued_send.active && operation == conn->queued_send.operation)) {
            reason = 2;
        }
    }
    if (reason != 0) {
        emit_send_result(slot, operation, 0, reason);
        return;
    }

    uint32_t index = channel - 1;
    conn->send_available_bytes[index] -= payload_bytes;
    conn->send_available_slots[index]--;
    conn->send_reserved_bytes[index] += payload_bytes;
    conn->send_reserved_slots[index]++;
    if (conn->send_operation != 0) {
        struct outbound_message *queued = &conn->queued_send;
        queued->active = 1;
        queued->frame_payload_offset = 0;
        queued->operation = operation;
        queued->channel = channel;
        queued->buffer_slot = buffer_slot;
        queued->buffer_generation = buffer_generation;
        queued->buffer_offset = buffer_offset;
        queued->payload_bytes = payload_bytes;
        queued->part_count = part_count;
        for (uint32_t i = 0; i < part_count; i++) {
            queued->part_lengths[i] = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PART_LENGTH_0 + i * 4);
        }
        emit_send_result(slot, operation, 1, 0);
        return;
    }
    conn->send_operation = operation;
    conn->send_channel = channel;
    conn->send_buffer_slot = buffer_slot;
    conn->send_buffer_generation = buffer_generation;
    conn->send_buffer_offset = buffer_offset;
    conn->send_payload_bytes = payload_bytes;
    conn->send_part_count = part_count;
    for (uint32_t i = 0; i < part_count; i++) {
        conn->send_part_lengths[i] = read_u32(payload + PLECTO_ABI_EVENT_SUBMIT_SEND_PART_LENGTH_0 + i * 4);
    }
    conn->send_frame_payload_offset = 0;
    conn->send_started = 0;
    emit_send_result(slot, operation, 1, 0);
    conn->write_phase = WRITE_DATA;
    prepare_data_frame(conn);
    emit_write(slot);
}

static void start_send_write(uint32_t slot) {
    struct connection *conn = &connections[slot];
    conn->send_started = 1;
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
        start_credit_write(slot);
    } else if (conn->write_phase == WRITE_DATA) {
        if (conn->send_frame_payload_offset + conn->send_frame_payload_bytes < conn->send_payload_bytes) {
            conn->send_frame_payload_offset += conn->send_frame_payload_bytes;
            conn->send_started = 0;
            alternate_send(conn);
            prepare_data_frame(conn);
            emit_write(slot);
            return;
        }
        uint32_t index = conn->send_channel - 1;
        const struct declaration *target = index < MAX_CHANNELS && conn->remote_ids[index] != 0
                                               ? &conn->manifest[conn->remote_ids[index] - 1]
                                               : 0;
        if (index >= MAX_CHANNELS || conn->send_operation == 0 || !conn->send_started ||
            target == 0 || conn->send_outstanding_bytes[index] > target->window_bytes ||
            conn->send_payload_bytes > target->window_bytes - conn->send_outstanding_bytes[index] ||
            conn->send_outstanding_slots[index] >= target->window_messages ||
            conn->send_reserved_slots[index] == 0 || conn->send_reserved_bytes[index] < conn->send_payload_bytes ||
            UINT64_MAX - conn->send_outstanding_bytes[index] < conn->send_payload_bytes ||
            conn->send_outstanding_slots[index] == UINT64_MAX) {
            abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
            return;
        }
        conn->send_reserved_bytes[index] -= conn->send_payload_bytes;
        conn->send_reserved_slots[index]--;
        conn->send_outstanding_bytes[index] += conn->send_payload_bytes;
        conn->send_outstanding_slots[index]++;
        conn->write_phase = WRITE_DONE;
        if (conn->deferred_credit) {
            uint32_t deferred_index = conn->deferred_credit_channel - 1;
            const struct declaration *deferred_target = deferred_index < MAX_CHANNELS &&
                                                                 conn->remote_ids[deferred_index] != 0
                                                             ? &conn->manifest[conn->remote_ids[deferred_index] - 1]
                                                             : 0;
            if (deferred_index != index || conn->send_outstanding_bytes[index] < conn->deferred_credit_bytes ||
                conn->send_outstanding_slots[index] < conn->deferred_credit_slots ||
                deferred_target == 0 || conn->send_reserved_bytes[index] > deferred_target->window_bytes ||
                conn->send_available_bytes[index] >
                    deferred_target->window_bytes - conn->send_reserved_bytes[index] ||
                conn->deferred_credit_bytes > deferred_target->window_bytes - conn->send_available_bytes[index] -
                                                  conn->send_reserved_bytes[index] ||
                conn->send_reserved_slots[index] > deferred_target->window_messages ||
                conn->send_available_slots[index] >
                    deferred_target->window_messages - conn->send_reserved_slots[index] ||
                conn->deferred_credit_slots > deferred_target->window_messages -
                                                  conn->send_available_slots[index] -
                                                  conn->send_reserved_slots[index]) {
                abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
                return;
            }
            conn->send_outstanding_bytes[index] -= conn->deferred_credit_bytes;
            conn->send_outstanding_slots[index] -= conn->deferred_credit_slots;
            conn->send_available_bytes[index] += conn->deferred_credit_bytes;
            conn->send_available_slots[index] += conn->deferred_credit_slots;
            conn->deferred_credit = 0;
            conn->deferred_credit_channel = 0;
            conn->deferred_credit_bytes = 0;
            conn->deferred_credit_slots = 0;
        }
        release_send(slot, 1);
        if (conn->phase == CREDIT_WAIT_WRITE) {
            conn->phase = DATA_HEADER;
            start_credit_write(slot);
            if (conn->phase == DATA_HEADER && conn->write_phase == WRITE_DONE && conn->operation == 0) {
                emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
            }
        } else {
            start_credit_write(slot);
            if (conn->phase == DATA_HEADER && conn->write_phase == WRITE_DONE && conn->operation == 0) {
                emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
            }
        }
    } else if (conn->write_phase == WRITE_CREDIT) {
        uint32_t index = conn->write_credit_channel - 1;
        if (index >= MAX_CHANNELS || conn->receive_spent_bytes[index] < conn->write_credit_bytes ||
            conn->receive_spent_slots[index] < conn->write_credit_slots) {
            abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
            return;
        }
        conn->receive_spent_bytes[index] -= conn->write_credit_bytes;
        conn->receive_spent_slots[index] -= conn->write_credit_slots;
        conn->write_credit_channel = 0;
        conn->write_credit_bytes = 0;
        conn->write_credit_slots = 0;
        conn->write_phase = WRITE_DONE;
        start_credit_write(slot);
        if (conn->phase == DATA_HEADER && conn->write_phase == WRITE_DONE && conn->operation == 0) {
            emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
        }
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
        emit(PLECTO_ABI_ACTION_REMOTE_READY, slot, 0, 0, 0, 0);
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

static void emit_assembly_deadline(uint32_t slot, uint32_t channel, uint32_t token, uint64_t deadline) {
    uint8_t payload[PLECTO_ABI_ACTION_ASSEMBLY_DEADLINE_SIZE];
    write_u32(payload + PLECTO_ABI_ACTION_ASSEMBLY_DEADLINE_MICROS_LOW, (uint32_t)deadline);
    write_u32(payload + PLECTO_ABI_ACTION_ASSEMBLY_DEADLINE_MICROS_HIGH, (uint32_t)(deadline >> 32));
    emit(PLECTO_ABI_ACTION_ASSEMBLY_DEADLINE, slot, token, channel, payload, sizeof(payload));
}

static void start_payload(uint32_t slot, uint32_t first) {
    struct connection *conn = &connections[slot];
    struct assembly *assembly = &conn->assemblies[conn->data_channel - 1];
    conn->payload_first = first;
    conn->payload_last = (conn->data_flags & 2u) != 0;
    conn->payload_size = conn->frame_payload_bytes;
    conn->payload_offset = first ? 0 : assembly->received_bytes;
    conn->payload_capacity = first ? assembly->total_bytes : assembly->total_bytes;
    conn->payload_slot = first ? FIRST_BUFFER_SLOT : assembly->buffer_slot;
    conn->payload_generation = first ? 0 : assembly->buffer_generation;
    if (first) {
        assembly->active = 1;
        assembly->total_bytes = conn->payload_capacity;
        assembly->received_bytes = 0;
        assembly->part_count = conn->part_count;
        for (uint32_t i = 0; i < conn->part_count; i++) {
            assembly->part_lengths[i] = conn->part_lengths[i];
        }
        conn->assembly_reserved_bytes += assembly->total_bytes;
        assembly->timer_operation = ++last_operation;
        assembly->deadline = conn->data_started_at + assembly_timeout;
        emit_assembly_deadline(slot, conn->data_channel, assembly->timer_operation, assembly->deadline);
    }

    uint8_t payload[PLECTO_ABI_ACTION_READ_PAYLOAD_SIZE];
    write_u32(payload + PLECTO_ABI_ACTION_READ_PAYLOAD_BUFFER_CAPACITY_BYTES, conn->payload_capacity);
    write_u32(payload + PLECTO_ABI_ACTION_READ_PAYLOAD_BUFFER_SLOT, conn->payload_slot);
    write_u32(payload + PLECTO_ABI_ACTION_READ_PAYLOAD_BUFFER_GENERATION, conn->payload_generation);
    write_u32(payload + PLECTO_ABI_ACTION_READ_PAYLOAD_BUFFER_OFFSET, conn->payload_offset);
    write_u32(payload + PLECTO_ABI_ACTION_READ_PAYLOAD_WANTED_BYTES, conn->payload_size);
    conn->phase = DATA_PAYLOAD;
    conn->operation = 0;
    conn->payload_operation = ++last_operation;
    emit(PLECTO_ABI_ACTION_READ_PAYLOAD, slot, conn->payload_operation, conn->data_channel, payload,
         sizeof(payload));
}

static int data_header(uint32_t slot, const uint8_t *header) {
    struct connection *conn = &connections[slot];
    uint32_t type_flags = read_be32(header);
    uint32_t channel = read_be32(header + 4);
    uint32_t size = read_be32(header + 8);
    if (type_flags == 0x504d0500) {
        uint32_t local = MAX_CHANNELS;
        for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
            if (conn->remote_ids[i] == channel && local_manifest[i].name_size != 0) {
                local = i;
                break;
            }
        }
        if (local == MAX_CHANNELS || size != 8 || channel == 0 || channel > MAX_CHANNELS) {
            return 0;
        }
        conn->data_channel = local + 1;
        conn->data_body = size;
        conn->phase = CREDIT_BODY;
        emit_read(PLECTO_ABI_ACTION_READ_DATA_METADATA, slot, 8);
        return 1;
    }
    if ((type_flags & ~3u) != 0x504d0400 || channel == 0 || channel > MAX_CHANNELS ||
        conn->remote_ids[channel - 1] == 0 || local_manifest[channel - 1].name_size == 0 ||
        size == 0 || size > MAX_DATA_BODY) {
        return 0;
    }
    uint32_t flags = type_flags & 3u;
    struct assembly *assembly = &conn->assemblies[channel - 1];
    if ((flags & 1u) != 0) {
        if (size < 8) {
            return 0;
        }
        if (assembly->delivered) {
            for (uint32_t i = 0; i < PLECTO_ABI_WIRE_HEADER_BYTES; i++) {
                conn->pending_data_header[i] = header[i];
            }
            conn->phase = DATA_WAIT_DELIVERY;
            return 1;
        }
        if (assembly->active) {
            return 0;
        }
    } else if (!assembly->active || size == 0) {
        return 0;
    }
    conn->data_channel = channel;
    conn->data_body = size;
    conn->data_flags = flags;
    conn->data_started_at = previous_time;
    if ((flags & 1u) != 0) {
        conn->phase = DATA_PREFIX;
        emit_read(PLECTO_ABI_ACTION_READ_DATA_METADATA, slot, 4);
    } else {
        conn->part_count = assembly->part_count;
        conn->frame_payload_bytes = size;
        uint64_t next = (uint64_t)assembly->received_bytes + size;
        if (size == 0 || next > assembly->total_bytes || next > MAX_ASSEMBLY_BYTES ||
            (((flags & 2u) != 0) != (next == assembly->total_bytes))) {
            return 0;
        }
        conn->phase = DATA_LENGTHS;
        start_payload(slot, 0);
    }
    return 1;
}

static void complete_credit_read(uint32_t slot, const uint8_t *payload) {
    struct connection *conn = &connections[slot];
    uint32_t index = conn->data_channel - 1;
    uint32_t bytes = read_be32(payload);
    uint32_t slots = read_be32(payload + 4);
    if (index >= MAX_CHANNELS || slots == 0 || conn->remote_ids[index] == 0) {
        abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
        return;
    }
    const struct declaration *target = &conn->manifest[conn->remote_ids[index] - 1];
    uint64_t outstanding_bytes = conn->send_outstanding_bytes[index];
    uint64_t outstanding_slots = conn->send_outstanding_slots[index];
    if (bytes <= outstanding_bytes && slots <= outstanding_slots) {
        if (conn->send_reserved_bytes[index] > target->window_bytes ||
            conn->send_available_bytes[index] > target->window_bytes - conn->send_reserved_bytes[index] ||
            conn->send_reserved_slots[index] > target->window_messages ||
            conn->send_available_slots[index] > target->window_messages - conn->send_reserved_slots[index] ||
            bytes > target->window_bytes - conn->send_available_bytes[index] - conn->send_reserved_bytes[index] ||
            slots > target->window_messages - conn->send_available_slots[index] - conn->send_reserved_slots[index]) {
            abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
            return;
        }
        conn->send_outstanding_bytes[index] -= bytes;
        conn->send_outstanding_slots[index] -= slots;
        conn->send_available_bytes[index] += bytes;
        conn->send_available_slots[index] += slots;
        conn->phase = DATA_HEADER;
        emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
        return;
    }

    uint64_t active_bytes = conn->send_operation != 0 && conn->send_channel == index + 1
                                ? conn->send_payload_bytes
                                : 0;
    uint64_t active_slots = conn->send_operation != 0 && conn->send_channel == index + 1 ? 1 : 0;
    if (conn->send_reserved_bytes[index] < active_bytes || conn->send_reserved_slots[index] < active_slots) {
        abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
        return;
    }
    uint64_t queued_bytes = conn->send_reserved_bytes[index] - active_bytes;
    uint64_t queued_slots = conn->send_reserved_slots[index] - active_slots;
    if (outstanding_bytes > target->window_bytes || active_bytes > target->window_bytes - outstanding_bytes ||
        outstanding_slots > target->window_messages || active_slots > target->window_messages - outstanding_slots) {
        abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
        return;
    }
    uint64_t combined_bytes = outstanding_bytes + active_bytes;
    uint64_t combined_slots = outstanding_slots + active_slots;
    if (conn->deferred_credit || conn->send_operation == 0 || !conn->send_started ||
        conn->write_phase != WRITE_DATA || conn->write_operation == 0 || conn->send_channel != index + 1 ||
        conn->send_frame_payload_offset + conn->send_frame_payload_bytes != conn->send_payload_bytes ||
        bytes > combined_bytes || slots > combined_slots ||
        queued_bytes > target->window_bytes ||
        conn->send_available_bytes[index] > target->window_bytes - queued_bytes ||
        bytes > target->window_bytes - conn->send_available_bytes[index] - queued_bytes ||
        queued_slots > target->window_messages ||
        conn->send_available_slots[index] > target->window_messages - queued_slots ||
        slots > target->window_messages - conn->send_available_slots[index] - queued_slots) {
        abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
        return;
    }
    conn->deferred_credit = 1;
    conn->deferred_credit_channel = index + 1;
    conn->deferred_credit_bytes = bytes;
    conn->deferred_credit_slots = slots;
    conn->phase = CREDIT_WAIT_WRITE;
}

static int data_prefix(uint32_t slot, const uint8_t *prefix) {
    struct connection *conn = &connections[slot];
    uint32_t word = read_be32(prefix);
    uint32_t count = word >> 16;
    uint32_t length_bytes = count * 4;
    if ((word & 0xffff) != 0 || count == 0 || count > MAX_PARTS || length_bytes > conn->data_body - 4) {
        return 0;
    }
    conn->part_count = count;
    conn->phase = DATA_LENGTHS;
    emit_read(PLECTO_ABI_ACTION_READ_DATA_METADATA, slot, length_bytes);
    return 1;
}

static int data_lengths(uint32_t slot, const uint8_t *table) {
    struct connection *conn = &connections[slot];
    const struct declaration *channel = &local_manifest[conn->data_channel - 1];
    uint64_t total = 0;
    uint32_t first = (conn->data_flags & 1u) != 0;
    struct assembly *assembly = &conn->assemblies[conn->data_channel - 1];
    if (first) {
        for (uint32_t i = 0; i < conn->part_count; i++) {
            conn->part_lengths[i] = read_be32(table + 4 * i);
            total += conn->part_lengths[i];
        }
        uint32_t table_bytes = 4 * conn->part_count;
        conn->frame_payload_bytes = conn->data_body - 4 - table_bytes;
        uint64_t active_after = conn->assembly_reserved_bytes + total;
        uint64_t spent_after = conn->receive_spent_bytes[conn->data_channel - 1] + total;
        uint64_t slots_after = conn->receive_spent_slots[conn->data_channel - 1] + 1;
        if (total > channel->message_bytes || total > MAX_ASSEMBLY_BYTES ||
            active_after > peer_receive.payload ||
            spent_after > channel->window_bytes || slots_after > channel->window_messages ||
            conn->data_started_at > UINT64_MAX - assembly_timeout ||
            (uint64_t)conn->frame_payload_bytes > total ||
            ((conn->data_flags & 2u) != 0 && conn->frame_payload_bytes != total) ||
            ((conn->data_flags & 2u) == 0 && (total == 0 || conn->frame_payload_bytes == 0 ||
                                               conn->frame_payload_bytes >= total)) ||
            (total == 0 && (conn->data_flags != 3u || conn->frame_payload_bytes != 0))) {
            return 0;
        }
        conn->receive_spent_bytes[conn->data_channel - 1] = spent_after;
        conn->receive_spent_slots[conn->data_channel - 1] = slots_after;
        assembly->total_bytes = (uint32_t)total;
    } else {
        uint64_t next = (uint64_t)assembly->received_bytes + conn->frame_payload_bytes;
        if (conn->frame_payload_bytes == 0 || next > assembly->total_bytes ||
            (((conn->data_flags & 2u) != 0) != (next == assembly->total_bytes))) {
            return 0;
        }
    }
    start_payload(slot, first);
    return 1;
}

static void abort_stream(uint32_t slot, uint32_t reason) {
    struct connection *conn = &connections[slot];
    conn->phase = ABORTED;
    conn->abort_reason = reason;
    conn->negotiation_deadline = 0;
    conn->operation = 0;
    conn->payload_operation = 0;
    emit(PLECTO_ABI_ACTION_ABORT_STREAM, slot, 0, 0, 0, 0);
}

static void complete_read(uint32_t slot, const uint8_t *payload) {
    struct connection *conn = &connections[slot];
    conn->operation = 0;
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
    case DATA_HEADER:
        if (data_header(slot, payload)) {
            return;
        }
        break;
    case CREDIT_BODY:
        complete_credit_read(slot, payload);
        return;
    case DATA_PREFIX:
        if (data_prefix(slot, payload)) {
            return;
        }
        break;
    case DATA_LENGTHS:
        if (data_lengths(slot, payload)) {
            return;
        }
        break;
    case REMOTE_READY:
    case DATA_PAYLOAD:
    case DATA_WAIT_DELIVERY:
    case CREDIT_WAIT_WRITE:
    case ABORTED:
    case CLOSED:
        break;
    }

    abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
}

static void complete_payload(uint32_t slot, const uint8_t *payload) {
    struct connection *conn = &connections[slot];
    uint32_t channel = conn->data_channel;
    struct assembly *assembly = &conn->assemblies[channel - 1];
    if (conn->payload_first) {
        assembly->buffer_slot = read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_BUFFER_SLOT);
        assembly->buffer_generation = read_u32(payload + PLECTO_ABI_EVENT_PAYLOAD_COMPLETE_BUFFER_GENERATION);
    }
    assembly->received_bytes += conn->payload_size;
    conn->payload_operation = 0;
    if (conn->payload_last) {
        assembly->delivery_operation = ++last_operation;
        assembly->active = 0;
        assembly->delivered = 1;
        uint32_t timer = assembly->timer_operation;
        assembly->timer_operation = 0;
        emit_assembly_deadline(slot, channel, timer, 0);

        uint8_t metadata[PLECTO_ABI_ACTION_DELIVER_MAX_PAYLOAD_BYTES];
        write_u32(metadata + PLECTO_ABI_ACTION_DELIVER_BUFFER_SLOT, assembly->buffer_slot);
        write_u32(metadata + PLECTO_ABI_ACTION_DELIVER_BUFFER_GENERATION, assembly->buffer_generation);
        write_u32(metadata + PLECTO_ABI_ACTION_DELIVER_PAYLOAD_BYTES, assembly->total_bytes);
        write_u32(metadata + PLECTO_ABI_ACTION_DELIVER_PART_COUNT, assembly->part_count);
        for (uint32_t i = 0; i < assembly->part_count; i++) {
            write_u32(metadata + PLECTO_ABI_ACTION_DELIVER_SIZE + i * 4, assembly->part_lengths[i]);
        }
        emit(PLECTO_ABI_ACTION_DELIVER, slot, assembly->delivery_operation, channel, metadata,
             PLECTO_ABI_ACTION_DELIVER_SIZE + assembly->part_count * 4);
        conn->phase = DATA_HEADER;
        emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
    } else {
        conn->phase = DATA_HEADER;
        emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
    }
}

static void release_delivery(uint32_t slot, uint32_t operation) {
    struct connection *conn = &connections[slot];
    struct assembly *assembly = delivery_by_operation(conn, operation);
    if (assembly == 0) {
        abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
        return;
    }
    uint32_t index = (uint32_t)(assembly - conn->assemblies);
    uint8_t metadata[PLECTO_ABI_ACTION_RELEASE_BUFFER_SIZE];
    write_u32(metadata + PLECTO_ABI_ACTION_RELEASE_BUFFER_BUFFER_SLOT, assembly->buffer_slot);
    write_u32(metadata + PLECTO_ABI_ACTION_RELEASE_BUFFER_BUFFER_GENERATION, assembly->buffer_generation);
    assembly->delivery_operation = 0;
    assembly->buffer_generation = 0;
    if (assembly->delivered) {
        if (conn->phase != CLOSED && conn->phase != ABORTED) {
            uint64_t bytes = assembly->total_bytes;
            uint64_t in_flight_bytes = conn->write_phase == WRITE_CREDIT && conn->write_credit_channel == index + 1
                                           ? conn->write_credit_bytes
                                           : 0;
            uint64_t in_flight_slots = conn->write_phase == WRITE_CREDIT && conn->write_credit_channel == index + 1
                                           ? conn->write_credit_slots
                                           : 0;
            uint64_t queued_bytes = conn->credit_pending_bytes[index] + bytes + in_flight_bytes;
            uint64_t queued_slots = conn->credit_pending_slots[index] + 1 + in_flight_slots;
            if (queued_bytes > conn->receive_spent_bytes[index] || queued_slots > conn->receive_spent_slots[index] ||
                queued_bytes > local_manifest[index].window_bytes ||
                queued_slots > local_manifest[index].window_messages) {
                abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
            } else {
                conn->credit_pending_bytes[index] += bytes;
                conn->credit_pending_slots[index]++;
            }
        }
        conn->assembly_reserved_bytes -= assembly->total_bytes;
        assembly->delivered = 0;
        assembly->total_bytes = 0;
        assembly->received_bytes = 0;
        assembly->part_count = 0;
        assembly->buffer_generation = 0;
        assembly->timer_operation = 0;
        assembly->deadline = 0;
    }
    release_receive(conn);
    emit(PLECTO_ABI_ACTION_RELEASE_BUFFER, slot, 0, 0, metadata, sizeof(metadata));
    if (conn->phase != CLOSED) {
        if (conn->phase != ABORTED) {
            start_credit_write(slot);
            if (conn->phase != ABORTED) {
                if (conn->phase == DATA_WAIT_DELIVERY) {
                    conn->phase = DATA_HEADER;
                    if (!data_header(slot, conn->pending_data_header)) {
                        abort_stream(slot, PLECTO_ABI_CLOSE_PROTOCOL);
                    }
                } else if (conn->phase == DATA_HEADER && conn->operation == 0) {
                    emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
                }
            }
        }
    }
}

static void transport_closed(uint32_t slot, uint32_t reason) {
    struct connection *conn = &connections[slot];
    if (conn->phase == ABORTED) {
        reason = conn->abort_reason;
    } else if (reason == PLECTO_ABI_CLOSE_EOF && conn->phase != DATA_HEADER &&
               conn->phase != DATA_WAIT_DELIVERY) {
        reason = PLECTO_ABI_CLOSE_TRUNCATED;
    }
    conn->operation = 0;
    conn->write_operation = 0;
    conn->payload_operation = 0;
    conn->phase = CLOSED;
    conn->write_credit_channel = 0;
    conn->write_credit_bytes = 0;
    conn->write_credit_slots = 0;
    if (conn->send_operation != 0) {
        release_send(slot, 2);
    }
    release_queued_send(slot, 2);
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        conn->credit_pending_bytes[i] = 0;
        conn->credit_pending_slots[i] = 0;
        conn->receive_spent_bytes[i] = 0;
        conn->receive_spent_slots[i] = 0;
        conn->send_available_bytes[i] = 0;
        conn->send_available_slots[i] = 0;
        conn->send_reserved_bytes[i] = 0;
        conn->send_reserved_slots[i] = 0;
        conn->send_outstanding_bytes[i] = 0;
        conn->send_outstanding_slots[i] = 0;
    }
    conn->deferred_credit = 0;
    conn->deferred_credit_channel = 0;
    conn->deferred_credit_bytes = 0;
    conn->deferred_credit_slots = 0;
    conn->negotiation_deadline = 0;
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        struct assembly *assembly = &conn->assemblies[i];
        if (assembly->active) {
            conn->assembly_reserved_bytes -= assembly->total_bytes;
            assembly->active = 0;
            assembly->total_bytes = 0;
            assembly->received_bytes = 0;
            assembly->part_count = 0;
            assembly->buffer_generation = 0;
            assembly->timer_operation = 0;
            assembly->deadline = 0;
        }
    }
    release_receive(conn);

    uint8_t metadata[PLECTO_ABI_ACTION_PEER_CLOSED_SIZE];
    write_u32(metadata + PLECTO_ABI_ACTION_PEER_CLOSED_REASON, reason);
    emit(PLECTO_ABI_ACTION_PEER_CLOSED, slot, 0, 0, metadata, sizeof(metadata));
}

static void attach(uint32_t slot, uint32_t generation) {
    struct connection *conn = &connections[slot];
    conn->generation = generation;
    if (!reserve_receive(conn)) {
        conn->phase = CLOSED;
        emit(PLECTO_ABI_ACTION_ATTACH_REFUSED, slot, 0, 0, 0, 0);
        return;
    }
    conn->phase = HELLO_HEADER;
    conn->write_phase = WRITE_HELLO;
    conn->write_channel = 0;
    conn->write_credit_channel = 0;
    conn->write_credit_bytes = 0;
    conn->write_credit_slots = 0;
    for (uint32_t i = 0; i < MAX_CHANNELS; i++) {
        conn->manifest[i].name_size = 0;
        conn->remote_ids[i] = 0;
        conn->credit_pending_bytes[i] = 0;
        conn->credit_pending_slots[i] = 0;
        conn->receive_spent_bytes[i] = 0;
        conn->receive_spent_slots[i] = 0;
        conn->send_available_bytes[i] = 0;
        conn->send_available_slots[i] = 0;
        conn->send_reserved_bytes[i] = 0;
        conn->send_reserved_slots[i] = 0;
        conn->send_outstanding_bytes[i] = 0;
        conn->send_outstanding_slots[i] = 0;
    }
    conn->deferred_credit = 0;
    conn->deferred_credit_channel = 0;
    conn->deferred_credit_bytes = 0;
    conn->deferred_credit_slots = 0;
    conn->queued_send.active = 0;
    conn->queued_send.operation = 0;
    conn->queued_send.channel = 0;
    conn->queued_send.buffer_slot = 0;
    conn->queued_send.buffer_generation = 0;
    conn->queued_send.buffer_offset = 0;
    conn->queued_send.payload_bytes = 0;
    conn->queued_send.frame_payload_offset = 0;
    for (uint32_t i = 0; i < MAX_PARTS; i++) {
        conn->queued_send.part_lengths[i] = 0;
    }
    conn->queued_send.part_count = 0;
    clear_send(conn);

    emit_read(PLECTO_ABI_ACTION_READ_HEADER, slot, PLECTO_ABI_WIRE_HEADER_BYTES);
    build_write(conn, 0x504d0100, 0, 8);
    write_be32(conn->write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES, 1);
    write_be32(conn->write_bytes + PLECTO_ABI_WIRE_HEADER_BYTES + 4, 0);
    emit_write(slot);

    conn->negotiation_deadline = previous_time + negotiation_timeout;
    uint8_t metadata[PLECTO_ABI_ACTION_NEGOTIATION_DEADLINE_SIZE];
    write_u32(metadata + PLECTO_ABI_ACTION_NEGOTIATION_DEADLINE_MICROS_LOW, (uint32_t)conn->negotiation_deadline);
    write_u32(metadata + PLECTO_ABI_ACTION_NEGOTIATION_DEADLINE_MICROS_HIGH, (uint32_t)(conn->negotiation_deadline >> 32));
    emit(PLECTO_ABI_ACTION_NEGOTIATION_DEADLINE, slot, 0, 0, metadata, sizeof(metadata));
}

static void apply(uint32_t index) {
    const uint8_t *event = event_at(index);
    uint32_t slot = record_word(event, PLECTO_ABI_RECORD_CONNECTION_SLOT);
    if (stale_completion(&connections[slot], event)) {
        return;
    }
    switch (record_word(event, PLECTO_ABI_RECORD_KIND)) {
    case PLECTO_ABI_EVENT_ATTACH:
        attach(slot, record_word(event, PLECTO_ABI_RECORD_GENERATION));
        break;
    case PLECTO_ABI_EVENT_WRITE_COMPLETE:
        complete_write(slot, input_bytes(event));
        break;
    case PLECTO_ABI_EVENT_METADATA_READ:
        complete_read(slot, input_bytes(event));
        break;
    case PLECTO_ABI_EVENT_PAYLOAD_COMPLETE:
        complete_payload(slot, input_bytes(event));
        break;
    case PLECTO_ABI_EVENT_SUBMIT_SEND:
        submit_send(slot, event);
        break;
    case PLECTO_ABI_EVENT_SEND_WRITE_STARTED:
        start_send_write(slot);
        break;
    case PLECTO_ABI_EVENT_DELIVERY_RELEASED:
        release_delivery(slot, record_word(event, PLECTO_ABI_RECORD_OPERATION_ID));
        break;
    case PLECTO_ABI_EVENT_TRANSPORT_CLOSED:
        transport_closed(slot, read_u32(input_bytes(event) + PLECTO_ABI_EVENT_TRANSPORT_CLOSED_REASON));
        break;
    case PLECTO_ABI_EVENT_NEGOTIATION_EXPIRED:
        if (connections[slot].negotiation_deadline != 0 &&
            record_word(event, PLECTO_ABI_RECORD_GENERATION) == connections[slot].generation) {
            abort_stream(slot, PLECTO_ABI_CLOSE_TIMEOUT);
        }
        break;
    case PLECTO_ABI_EVENT_ASSEMBLY_EXPIRED: {
        uint32_t channel = record_word(event, PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID);
        uint32_t token = record_word(event, PLECTO_ABI_RECORD_OPERATION_ID);
        struct connection *conn = &connections[slot];
        struct assembly *assembly = &conn->assemblies[channel - 1];
        if (record_word(event, PLECTO_ABI_RECORD_GENERATION) == conn->generation && assembly->active &&
            assembly->timer_operation == token) {
            abort_stream(slot, PLECTO_ABI_CLOSE_TIMEOUT);
        }
        break;
    }
    }
}

_Static_assert(PLECTO_ABI_BATCH_SLOTS * PLECTO_ABI_ACTIONS_PER_EVENT *
               PLECTO_ABI_ACTION_METADATA_STRIDE <= PLECTO_ABI_CAPACITY_OUTPUT_METADATA,
               "there must be room for the worst case action batch");
_Static_assert(PLECTO_ABI_ACTION_WRITE_FRAME_MAX_PAYLOAD_BYTES <= PLECTO_ABI_ACTION_METADATA_STRIDE &&
               PLECTO_ABI_ACTION_WRITE_DATA_FRAME_MAX_PAYLOAD_BYTES <= PLECTO_ABI_ACTION_METADATA_STRIDE &&
               PLECTO_ABI_ACTION_DELIVER_MAX_PAYLOAD_BYTES <= PLECTO_ABI_ACTION_METADATA_STRIDE,
               "all action payloads fit their metadata stride");
_Static_assert(PLECTO_ABI_ACTION_DELIVER_SIZE + MAX_PARTS * 4 <= PLECTO_ABI_ACTION_DELIVER_MAX_PAYLOAD_BYTES,
               "delivery metadata must fit all part lengths");
_Static_assert(PLECTO_ABI_ACTIONS_PER_EVENT >= 5, "two queued sends can emit five actions on close");
_Static_assert(PLECTO_ABI_WIRE_HEADER_BYTES + MAX_DECLARATION <= PLECTO_ABI_ACTION_WRITE_FRAME_MAX_PAYLOAD_BYTES,
               "a declaration must fit a frame write");
_Static_assert(PLECTO_ABI_ACTION_READ_HEADER_SIZE == PLECTO_ABI_ACTION_READ_HELLO_SIZE &&
               PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES == PLECTO_ABI_ACTION_READ_HELLO_WANTED_BYTES &&
               PLECTO_ABI_ACTION_READ_HEADER_SIZE == PLECTO_ABI_ACTION_READ_DECLARATION_SIZE &&
               PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES == PLECTO_ABI_ACTION_READ_DECLARATION_WANTED_BYTES &&
               PLECTO_ABI_ACTION_READ_HEADER_SIZE == PLECTO_ABI_ACTION_READ_DATA_METADATA_SIZE &&
               PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES == PLECTO_ABI_ACTION_READ_DATA_METADATA_WANTED_BYTES,
               "metadata read actions share one layout");
_Static_assert(MAX_DECLARATION <= PLECTO_ABI_EVENT_METADATA_READ_MAX_PAYLOAD_BYTES &&
               MAX_DECLARATION <= PLECTO_ABI_CAPACITY_INPUT_METADATA,
               "metadata read must fit a declaration");
_Static_assert(MAX_PARTS * 4 <= PLECTO_ABI_EVENT_METADATA_READ_MAX_PAYLOAD_BYTES &&
               MAX_PARTS * 4 <= PLECTO_ABI_CAPACITY_INPUT_METADATA,
               "metadata read must fit a complete length table");

int32_t step(uint32_t event_count, uint32_t metadata_bytes, uint32_t now_lo, uint32_t now_hi) {
    if (state != ACTIVE) {
        return fail(PLECTO_ABI_ERROR_STATE);
    }
    uint64_t now = (uint64_t)now_hi << 32 | now_lo;
    if (event_count > PLECTO_ABI_BATCH_SLOTS || metadata_bytes > PLECTO_ABI_CAPACITY_INPUT_METADATA ||
        event_count * PLECTO_ABI_ACTIONS_PER_EVENT > UINT32_MAX - last_operation || now < previous_time ||
        !valid_events(event_count, metadata_bytes, now)) {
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

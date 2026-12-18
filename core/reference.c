#include <stdint.h>

#include <abi_layout.h>

static uint8_t memory[PLECTO_ABI_MEMORY_SIZE];
static uint32_t generations[PLECTO_ABI_MAX_CONNECTIONS];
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

static int valid_attaches(uint32_t count) {
    _Static_assert(PLECTO_ABI_MAX_CONNECTIONS <= 64, "batch tracking uses one bit per connection");
    uint64_t seen = 0;
    for (uint32_t i = 0; i < count; i++) {
        const uint8_t *event = event_at(i);
        uint32_t slot = read_u32(event + PLECTO_ABI_RECORD_CONNECTION_SLOT);
        if (read_u32(event + PLECTO_ABI_RECORD_KIND) != PLECTO_ABI_EVENT_ATTACH ||
            read_u32(event + PLECTO_ABI_RECORD_FLAGS) != 0 ||
            read_u32(event + PLECTO_ABI_RECORD_OPERATION_ID) != 0 ||
            read_u32(event + PLECTO_ABI_RECORD_GENERATION) == 0 ||
            read_u32(event + PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID) != 0 ||
            read_u32(event + PLECTO_ABI_RECORD_METADATA_OFFSET) != 0 ||
            read_u32(event + PLECTO_ABI_RECORD_METADATA_BYTES) != PLECTO_ABI_EVENT_ATTACH_SIZE ||
            slot >= connection_slots || generations[slot] != 0) {
            return 0;
        }
        uint64_t slot_bit = (uint64_t)1 << slot;
        if (seen & slot_bit) {
            return 0;
        }
        seen |= slot_bit;
    }
    return 1;
}

static void attach(uint32_t index) {
    const uint8_t *event = event_at(index);
    uint32_t slot = read_u32(event + PLECTO_ABI_RECORD_CONNECTION_SLOT);
    uint32_t generation = read_u32(event + PLECTO_ABI_RECORD_GENERATION);
    generations[slot] = generation;

    uint8_t *action = memory + PLECTO_ABI_OFFSET_ACTIONS + index * PLECTO_ABI_RECORD_SIZE;
    uint32_t offset = index * PLECTO_ABI_ACTION_READ_HEADER_SIZE;
    write_u32(action + PLECTO_ABI_RECORD_KIND, PLECTO_ABI_ACTION_READ_HEADER);
    write_u32(action + PLECTO_ABI_RECORD_FLAGS, 0);
    write_u32(action + PLECTO_ABI_RECORD_OPERATION_ID, slot + 1);
    write_u32(action + PLECTO_ABI_RECORD_CONNECTION_SLOT, slot);
    write_u32(action + PLECTO_ABI_RECORD_GENERATION, generation);
    write_u32(action + PLECTO_ABI_RECORD_LOCAL_CHANNEL_ID, 0);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_OFFSET, offset);
    write_u32(action + PLECTO_ABI_RECORD_METADATA_BYTES, PLECTO_ABI_ACTION_READ_HEADER_SIZE);
    write_u32(memory + PLECTO_ABI_OFFSET_OUTPUT_METADATA + offset + PLECTO_ABI_ACTION_READ_HEADER_WANTED_BYTES,
              PLECTO_ABI_WIRE_HEADER_BYTES);
}

_Static_assert(PLECTO_ABI_BATCH_SLOTS * PLECTO_ABI_ACTION_READ_HEADER_SIZE <= PLECTO_ABI_CAPACITY_OUTPUT_METADATA,
               "there must be room for one header request per event");

int32_t step(uint32_t event_count, uint32_t metadata_bytes, uint32_t now_lo, uint32_t now_hi) {
    if (state != ACTIVE) {
        return fail(PLECTO_ABI_ERROR_STATE);
    }
    uint64_t now = (uint64_t)now_hi << 32 | now_lo;
    if (event_count > PLECTO_ABI_BATCH_SLOTS || metadata_bytes != 0 ||
        now < previous_time || !valid_attaches(event_count)) {
        return fail(PLECTO_ABI_ERROR_BATCH);
    }

    previous_time = now;
    for (uint32_t index = 0; index < event_count; index++) {
        attach(index);
    }
    return (int32_t)event_count;
}

uint32_t pending(void) {
    return 0;
}

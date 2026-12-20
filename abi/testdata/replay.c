#include <stdint.h>
#include <stdio.h>

#include <abi_layout.h>

uint8_t *abi_native_memory(void);
uint32_t abi_version(void);
uint32_t region(uint32_t kind);
uint32_t capacity(uint32_t kind);
int32_t init(uint32_t config_bytes);
int32_t step(uint32_t event_count, uint32_t metadata_bytes, uint32_t now_lo, uint32_t now_hi);
uint32_t pending(void);

static uint32_t read_u32(const uint8_t *p) {
    return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24;
}

static int write_status(int32_t result) {
    uint32_t value = (uint32_t)result;
    uint8_t raw[] = {(uint8_t)value, (uint8_t)(value >> 8), (uint8_t)(value >> 16), (uint8_t)(value >> 24)};
    return fwrite(raw, 1, sizeof(raw), stdout) == sizeof(raw);
}

int main(void) {
    uint8_t *memory = abi_native_memory();
    uint8_t *config = memory + region(PLECTO_ABI_REGION_CONFIG);
    uint8_t *event = memory + region(PLECTO_ABI_REGION_EVENTS);
    uint8_t *input = memory + region(PLECTO_ABI_REGION_INPUT_METADATA);
    const uint8_t *action = memory + region(PLECTO_ABI_REGION_ACTIONS);
    const uint8_t *output = memory + region(PLECTO_ABI_REGION_OUTPUT_METADATA);

    uint8_t size_word[4];
    if (fread(size_word, 1, sizeof(size_word), stdin) != sizeof(size_word)) {
        return 1;
    }
    uint32_t config_bytes = read_u32(size_word);
    if (abi_version() != PLECTO_ABI_REVISION ||
        capacity(PLECTO_ABI_REGION_EVENTS) < PLECTO_ABI_RECORD_SIZE ||
        config_bytes > capacity(PLECTO_ABI_REGION_CONFIG) ||
        fread(config, 1, config_bytes, stdin) != config_bytes) {
        fputs("native runner could not initialize\n", stderr);
        return 1;
    }

    int32_t initialized = init(config_bytes);
    if (initialized != 0) {
        return !write_status(initialized) || fflush(stdout) != 0;
    }

    uint64_t now = 0;
    for (;;) {
        uint8_t batch[16];
        size_t count = fread(batch, 1, sizeof(batch), stdin);
        if (count == 0 && feof(stdin)) {
            return 0;
        }
        if (count != sizeof(batch)) {
            return 1;
        }
        uint64_t supplied = (uint64_t)read_u32(batch + 4) << 32 | read_u32(batch);
        now = supplied == 0 ? now + 1 : supplied;
        uint32_t event_count = read_u32(batch + 8);
        uint32_t size = read_u32(batch + 12);
        if (event_count > PLECTO_ABI_BATCH_SLOTS ||
            size > capacity(PLECTO_ABI_REGION_INPUT_METADATA) ||
            fread(event, PLECTO_ABI_RECORD_SIZE, event_count, stdin) != event_count ||
            fread(input, 1, size, stdin) != size) {
            fputs("native runner rejected an event\n", stderr);
            return 1;
        }

        int32_t result = step(event_count, size, (uint32_t)now, (uint32_t)(now >> 32));
        if (!write_status(result)) {
            return 1;
        }
        if (result < 0) {
            return fflush(stdout) != 0;
        }
        if ((uint32_t)result > event_count * PLECTO_ABI_ACTIONS_PER_EVENT || pending() != 0) {
            return 1;
        }

        for (int32_t i = 0; i < result; i++) {
            const uint8_t *record = action + (uint32_t)i * PLECTO_ABI_RECORD_SIZE;
            uint32_t offset = read_u32(record + PLECTO_ABI_RECORD_METADATA_OFFSET);
            size = read_u32(record + PLECTO_ABI_RECORD_METADATA_BYTES);
            uint32_t output_capacity = capacity(PLECTO_ABI_REGION_OUTPUT_METADATA);
            if (offset > output_capacity || size > output_capacity - offset ||
                fwrite(record, 1, PLECTO_ABI_RECORD_SIZE, stdout) != PLECTO_ABI_RECORD_SIZE ||
                fwrite(output + offset, 1, size, stdout) != size) {
                fputs("native runner could not write an action\n", stderr);
                return 1;
            }
        }
        if (fflush(stdout) != 0) {
            return 1;
        }
    }
}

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

int main(void) {
    uint8_t *memory = abi_native_memory();
    uint8_t *config = memory + region(PLECTO_ABI_REGION_CONFIG);
    uint8_t *events = memory + region(PLECTO_ABI_REGION_EVENTS);
    const uint8_t *actions = memory + region(PLECTO_ABI_REGION_ACTIONS);
    const uint8_t *output = memory + region(PLECTO_ABI_REGION_OUTPUT_METADATA);

    if (abi_version() != PLECTO_ABI_REVISION ||
        capacity(PLECTO_ABI_REGION_EVENTS) < PLECTO_ABI_RECORD_SIZE ||
        capacity(PLECTO_ABI_REGION_OUTPUT_METADATA) < PLECTO_ABI_ACTION_READ_HEADER_SIZE ||
        fread(config, 1, PLECTO_ABI_CONFIG_SIZE, stdin) != PLECTO_ABI_CONFIG_SIZE ||
        init(PLECTO_ABI_CONFIG_SIZE) != 0 ||
        fread(events, 1, PLECTO_ABI_RECORD_SIZE, stdin) != PLECTO_ABI_RECORD_SIZE ||
        step(1, 0, 1, 0) != 1 ||
        pending() != 0) {
        fputs("native runner could not complete the ATTACH step\n", stderr);
        return 1;
    }

    if (fwrite(actions, 1, PLECTO_ABI_RECORD_SIZE, stdout) != PLECTO_ABI_RECORD_SIZE ||
        fwrite(output, 1, PLECTO_ABI_ACTION_READ_HEADER_SIZE, stdout) != PLECTO_ABI_ACTION_READ_HEADER_SIZE) {
        fputs("native runner could not write the read action\n", stderr);
        return 1;
    }
    return 0;
}

/* SPDX-License-Identifier: MIT */
#include <stdint.h>

extern uint32_t stack_top, rom_data, data_start, data_end, bss_start, bss_end;
extern int main(void);

static void reset(void)
{
    const uint32_t *source = &rom_data;
    for (uint32_t *word = &data_start; word < &data_end; ++word)
        *word = *source++;
    for (uint32_t *word = &bss_start; word < &bss_end; ++word)
        *word = 0;
    (void)main();
    for (;;)
        __asm__ volatile("wfi");
}

static void fault(void)
{
    for (;;)
        __asm__ volatile("wfi");
}

__attribute__((section(".vectors"), used))
static const uintptr_t vectors[] = {
    (uintptr_t)&stack_top, (uintptr_t)reset, (uintptr_t)fault, (uintptr_t)fault
};

/* SPDX-License-Identifier: MIT */
#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#define REG(address) (*(volatile uint32_t *)(address))

extern uint32_t _stack_top, _data_load, _data_start, _data_end, _bss_start, _heap_start, _heap_limit;
extern int crisp_stm32f030_circuit_init(void);
extern int crisp_stm32_program(void);

void reset(void);
static __attribute__((noreturn)) void fault(void)
{
    for (;;) __asm__ volatile ("wfi");
}

__attribute__((section(".vectors"), used))
static const uintptr_t vectors[16] = {
    (uintptr_t)&_stack_top, (uintptr_t)reset, (uintptr_t)fault, (uintptr_t)fault
};

int _write(int fd, const char *buffer, int count)
{
    int i;
    if (fd != 1 && fd != 2) return -1;
    for (i = 0; i < count; ++i) {
        while (!(REG(0x4001381cUL) & (1U << 7))) {}
        REG(0x40013828UL) = (unsigned char)buffer[i];
    }
    return count;
}

void *_sbrk(ptrdiff_t amount)
{
    static char *end = (char *)&_heap_start;
    char *start = end;
    if (amount < (char *)&_heap_start - end || amount > (char *)&_heap_limit - end) {
        errno = ENOMEM;
        return (void *)-1;
    }
    end += amount;
    return start;
}

void _exit(int status)
{
    (void)status;
    while (!(REG(0x4001381cUL) & (1U << 6))) {}
    fault();
}

void reset(void)
{
    uint32_t *target, *source = &_data_load;
    for (target = &_data_start; target != &_data_end;) *target++ = *source++;
    for (target = &_bss_start; target != &_heap_start;) *target++ = 0;

    REG(0x40021014UL) |= 1U << 17; /* GPIOA */
    REG(0x40021018UL) |= 1U << 14; /* USART1 */
    REG(0x48000024UL) = (REG(0x48000024UL) & ~(15U << 4)) | (1U << 4); /* PA9 AF1 */
    REG(0x48000000UL) = (REG(0x48000000UL) & ~(3U << 18)) | (2U << 18);
    REG(0x4001380cUL) = 69; /* 8 MHz / 115200 baud */
    REG(0x40013800UL) = (1U << 3) | 1U;
    setvbuf(stdout, NULL, _IONBF, 0);
    if (crisp_stm32f030_circuit_init()) {
        puts("BUS ERROR INIT");
        _exit(1);
    }
    _exit(crisp_stm32_program());
}

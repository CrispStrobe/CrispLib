/* SPDX-License-Identifier: MIT */
#include <errno.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#include "stm32-registers.h"

extern uint32_t _stack_top, _data_load, _data_start, _data_end, _bss_start, _heap_start, _heap_limit;
extern int crisp_stm32f030_circuit_init(void);
extern int crisp_stm32_program(void);
#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_LCD16_EXAMPLE)
extern int crisp_lcd_console_write(const char *text, int length);
#elif defined(CRISP_SSD1306_CANVAS_EXAMPLE)
extern int crisp_oled_console_write(const char *text, int length);
#endif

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
#if defined(CRISP_LCD20_EXAMPLE) || defined(CRISP_LCD16_EXAMPLE)
    if (fd == 1 && crisp_lcd_console_write(buffer, count))
        return count;
#elif defined(CRISP_SSD1306_CANVAS_EXAMPLE)
    if (fd == 1 && crisp_oled_console_write(buffer, count))
        return count;
#endif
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

    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_USART_CLOCK |= PIN(14);
    GPIO_AF_HIGH = (GPIO_AF_HIGH & ~(15U << 4)) | (1U << 4); /* PA9 AF1 */
    GPIO_MODE = (GPIO_MODE & ~(3U << 18)) | (2U << 18);
    REG(0x4001380cUL) = STM32_USART1_BRR; /* 115200 baud */
    REG(0x40013800UL) = (1U << 3) | 1U;
    setvbuf(stdout, NULL, _IONBF, 0);
    if (crisp_stm32f030_circuit_init()) {
        puts("BUS ERROR INIT");
        _exit(1);
    }
    _exit(crisp_stm32_program());
}

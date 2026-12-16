/* SPDX-License-Identifier: MIT */
/* Standalone reset-clock STM32F030. TIM3 drives PA6 and PA7 in AF1. */
#include <stdint.h>
#include "stm32-registers.h"

#define GPIO_AF_LOW REG(STM32_GPIOA + 0x20UL)
#define TIM3(offset) REG(0x40000400UL + (offset))
#define TIM3_CONTROL TIM3(0x00UL)
#define TIM3_STATUS TIM3(0x10UL)
#define TIM3_EVENT TIM3(0x14UL)
#define TIM3_MODE TIM3(0x18UL)
#define TIM3_OUTPUT TIM3(0x20UL)
#define TIM3_PRESCALE TIM3(0x28UL)
#define TIM3_PERIOD TIM3(0x2cUL)
#define TIM3_LEFT TIM3(0x34UL)
#define TIM3_RIGHT TIM3(0x38UL)
#define LEFT_STOP 1500u
#define RIGHT_STOP 1500u

extern uint32_t _stack_top;
void reset(void);

static void fault(void)
{
    for (;;) __asm__ volatile ("wfi");
}

__attribute__((section(".vectors"), used))
static const uintptr_t vectors[16] = {
    (uintptr_t)&_stack_top, (uintptr_t)reset, (uintptr_t)fault, (uintptr_t)fault
};

static void drive(unsigned left_us, unsigned right_us, unsigned frames)
{
    TIM3_LEFT = left_us;
    TIM3_RIGHT = right_us;
    TIM3_STATUS = 0;
    /* The first update transfers the buffered values to both channels. */
    do {
        while (!(TIM3_STATUS & 1u)) {}
        TIM3_STATUS = 0;
    } while (frames--);
}

void reset(void)
{
    unsigned side;

    /* This program uses no static RAM and starts directly from reset. */
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_TIMER_CLOCK |= PIN(1); /* TIM3. */
    (void)STM32_GPIO_CLOCK;
    (void)STM32_TIMER_CLOCK;

    GPIO_AF_LOW = (GPIO_AF_LOW & 0x00ffffffUL) | 0x11000000UL;
    GPIO_MODE = (GPIO_MODE & ~(15UL << 12)) | (10UL << 12);
    TIM3_PRESCALE = 7u; /* 8 MHz HSI / 8 gives one count per microsecond. */
    TIM3_PERIOD = 19999u;
    TIM3_MODE = 0x6868u; /* Both channels use PWM mode 1 and compare preload. */
    TIM3_LEFT = LEFT_STOP;
    TIM3_RIGHT = RIGHT_STOP;
    TIM3_EVENT = 1u;
    TIM3_OUTPUT = 0x11u; /* Enable both non-inverting outputs. */
    TIM3_CONTROL = 1u;

    drive(LEFT_STOP, RIGHT_STOP, 25u);
    for (side = 0; side < 4; ++side) {
        drive(LEFT_STOP + 200u, RIGHT_STOP - 200u, 50u);
        drive(LEFT_STOP, RIGHT_STOP, 10u);
        drive(LEFT_STOP + 150u, RIGHT_STOP + 150u, 25u);
        drive(LEFT_STOP, RIGHT_STOP, 10u);
    }
    drive(LEFT_STOP, RIGHT_STOP, 25u);
    for (;;) __asm__ volatile ("wfi"); /* TIM3 keeps sending neutral. */
}

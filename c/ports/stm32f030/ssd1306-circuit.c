/* SPDX-License-Identifier: MIT */
#include <crisp/circuit.h>
#include <crisp/ssd1306_canvas.h>

#include "i2c-pins.h"

#include "../../core/oled-canvas-circuit.h"

int crisp_stm32f030_circuit_init(void)
{
    STM32_GPIO_CLOCK |= STM32_GPIO_CLOCK_MASK;
    STM32_TIMER_CLOCK |= STM32_TIMER_CLOCK_MASK;
    GPIO_SET_RESET = PIN(SCL + 16) | PIN(SDA + 16);
    output(SCL, 0);
    output(SDA, 0);
    return bind_i2c(&bus, &bytes);
}

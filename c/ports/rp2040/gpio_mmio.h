/* SPDX-License-Identifier: MIT */
#ifndef CRISP_RP2040_GPIO_MMIO_H
#define CRISP_RP2040_GPIO_MMIO_H

#ifdef CRISP_RP2350_SDK
#include <hardware/gpio.h>
#include <hardware/structs/iobank0.h>
#include <hardware/structs/padsbank0.h>
#include <hardware/structs/sio.h>
#include <hardware/timer.h>

#define GPIO_IN (sio_hw->gpio_in)
#define GPIO_OUT_SET (sio_hw->gpio_set)
#define GPIO_OUT_CLR (sio_hw->gpio_clr)
#define GPIO_OE (sio_hw->gpio_oe)
#define GPIO_CTRL(pin) (iobank0_hw->io[(pin)].ctrl)
#define PADS_GPIO(pin) (pads_bank0_hw->io[(pin)])
#define TIMER_LOW time_us_32()
#define PADS_PULL_UP PADS_BANK0_GPIO0_PUE_BITS
#else
#define MMIO(address) (*(volatile unsigned long *)(address))
#define GPIO_IN MMIO(0xd0000004UL)
#ifdef CRISP_RP2350_ACK
#define GPIO_OUT_SET MMIO(0xd0000018UL)
#define GPIO_OUT_CLR MMIO(0xd0000020UL)
#define GPIO_OE MMIO(0xd0000030UL)
#define GPIO_OE_SET MMIO(0xd0000038UL)
#define GPIO_OE_CLR MMIO(0xd0000040UL)
#define GPIO_CTRL(pin) MMIO(0x40028004UL + 8UL * (pin))
#define PADS_GPIO(pin) MMIO(0x40038004UL + 4UL * (pin))
#define TIMER_LOW MMIO(0x400b0028UL)
#define PADS_ISOLATION (1UL << 8)
#else
#define GPIO_OUT_SET MMIO(0xd0000014UL)
#define GPIO_OUT_CLR MMIO(0xd0000018UL)
#define GPIO_OE MMIO(0xd0000020UL)
#define GPIO_OE_SET MMIO(0xd0000024UL)
#define GPIO_OE_CLR MMIO(0xd0000028UL)
#define GPIO_CTRL(pin) MMIO(0x40014004UL + 8UL * (pin))
#define PADS_GPIO(pin) MMIO(0x4001c004UL + 4UL * (pin))
#define TIMER_LOW MMIO(0x40054028UL)
#define PADS_ISOLATION 0UL
#endif
#define PADS_OUTPUT_DISABLE (1UL << 7)
#define PADS_INPUT_ENABLE (1UL << 6)
#define PADS_PULL_UP (1UL << 3)
#define PADS_PULLS (PADS_PULL_UP | (1UL << 2))
#define GPIO_FUNC_SIO 5
#endif

static int rp2040_gpio_usable(int pin)
{
    return (pin >= 0 && pin <= 22) || (pin >= 26 && pin <= 28);
}

static void rp2040_gpio_init(int pin, int output, int high)
{
#ifdef CRISP_RP2350_SDK
    gpio_init((unsigned)pin);
    gpio_disable_pulls((unsigned)pin);
    gpio_put((unsigned)pin, high != 0);
    gpio_set_dir((unsigned)pin, output != 0);
#else
    unsigned long mask = 1UL << pin;
    GPIO_OE_CLR = mask;
    if (high)
        GPIO_OUT_SET = mask;
    else
        GPIO_OUT_CLR = mask;
    PADS_GPIO(pin) = (PADS_GPIO(pin) & ~(PADS_OUTPUT_DISABLE | PADS_PULLS | PADS_ISOLATION)) | PADS_INPUT_ENABLE;
    GPIO_CTRL(pin) = GPIO_FUNC_SIO;
    if (output)
        GPIO_OE_SET = mask;
#endif
}

#endif

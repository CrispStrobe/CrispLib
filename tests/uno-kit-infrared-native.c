/* SPDX-License-Identifier: MIT */
/* Optional native Uno replay. Link against simavr and run with the native
 * uno-kit-infrared.hex built from either the CrispBASIC or Pascal example. */
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <avr_ioport.h>
#include <avr_uart.h>
#include <sim_avr.h>
#include <sim_hex.h>
#include <sim_io.h>
#include <sim_irq.h>

struct console {
    char text[512];
    unsigned int length;
};

static void output(struct avr_irq_t *irq, uint32_t byte, void *context)
{
    struct console *console = context;
    (void)irq;
    assert(console->length < sizeof console->text - 1);
    console->text[console->length++] = (char)byte;
    console->text[console->length] = '\0';
}

static void run_us(avr_t *avr, unsigned int us)
{
    const avr_cycle_count_t end = avr->cycle + 16 * (avr_cycle_count_t)us;
    while (avr->cycle < end) {
        const int state = avr_run(avr);
        assert(state != cpu_Done && state != cpu_Crashed);
    }
}

static void feed(avr_t *avr, avr_irq_t *pin, const unsigned int *durations, unsigned int count)
{
    unsigned int i;
    for (i = 0; i < count; ++i) {
        avr_raise_irq(pin, i & 1);
        run_us(avr, durations[i]);
    }
    avr_raise_irq(pin, 1);
}

static void frame(avr_t *avr, avr_irq_t *pin, const uint8_t bytes[4])
{
    unsigned int pulses[67];
    unsigned int i;
    pulses[0] = 9000;
    pulses[1] = 4500;
    for (i = 0; i < 32; ++i) {
        pulses[2 + 2 * i] = 560;
        pulses[3 + 2 * i] = bytes[i / 8] & (1U << (i % 8)) ? 1690 : 560;
    }
    pulses[66] = 560;
    feed(avr, pin, pulses, 67);
}

static void check_line(const char *text, int low, int high, int command, int result)
{
    int a, b, c, d;
    if (sscanf(text, " %d / %d %d %d", &a, &b, &c, &d) != 4 ||
        a != low || b != high || c != command || d != result) {
        fprintf(stderr, "Unexpected native UART output: %s\n", text);
        assert(0);
    }
}

int main(int argc, char **argv)
{
    struct console console = {{0}, 0};
    static const uint8_t power[] = {0, 255, 0x45, 0xba};
    static const uint8_t extended[] = {0x34, 0x12, 0x46, 0xb9};
    static const uint8_t corrupt[] = {0, 255, 0x45, 0xab};
    static const unsigned int repeat[] = {9000, 2250, 560};
    ihex_chunk_p chunks = NULL;
    avr_irq_t *pin, *uart;
    avr_t *avr;
    uint32_t flags = 0;
    unsigned int offset;
    int i, count;

    if (argc != 2) {
        fputs("Usage: uno-kit-infrared-native PATH_TO_FIRMWARE.hex\n", stderr);
        return 2;
    }
    count = read_ihex_chunks(argv[1], &chunks);
    assert(count > 0);
    avr = avr_make_mcu_by_name("atmega328p");
    assert(avr);
    assert(avr_init(avr) == 0);
    avr->frequency = 16000000;
    for (i = 0; i < count; ++i) avr_loadcode(avr, chunks[i].data, chunks[i].size, chunks[i].baseaddr);
    free_ihex_chunks(chunks);
    avr_ioctl(avr, AVR_IOCTL_UART_SET_FLAGS('0'), &flags);
    uart = avr_io_getirq(avr, AVR_IOCTL_UART_GETIRQ('0'), UART_IRQ_OUTPUT);
    pin = avr_io_getirq(avr, AVR_IOCTL_IOPORT_GETIRQ('B'), IOPORT_IRQ_PIN3);
    assert(pin && uart);
    avr_irq_register_notify(uart, output, &console);
    avr_raise_irq(pin, 1);
    run_us(avr, 25000);
    assert(console.length == 0);

    frame(avr, pin, power);
    run_us(avr, 42000);
    check_line(console.text, 0, 0, 69, 1);
    offset = console.length;
    feed(avr, pin, repeat, 3);
    run_us(avr, 98000);
    check_line(console.text + offset, 0, 0, 69, 2);
    offset = console.length;
    frame(avr, pin, extended);
    run_us(avr, 30000);
    check_line(console.text + offset, 52, 18, 70, 1);
    offset = console.length;
    frame(avr, pin, corrupt);
    run_us(avr, 160000);
    assert(console.length == offset);
    feed(avr, pin, repeat, 3);
    run_us(avr, 30000);
    assert(console.length == offset);
    avr_terminate(avr);
    return 0;
}

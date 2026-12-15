/* SPDX-License-Identifier: MIT */
/* Optional simavr replay. Build the Uno PIR example with 1 second warm-up
 * for this short waveform. The shipped example uses 60 seconds. */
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
    unsigned int length;
    char text[128];
};

static void output(struct avr_irq_t *irq, uint32_t byte, void *context)
{
    struct console *console = context;
    (void)irq;
    if (byte == '\r') return;
    assert(console->length < sizeof console->text - 1);
    console->text[console->length++] = (char)byte;
    console->text[console->length] = '\0';
}

static void run_ms(avr_t *avr, unsigned int ms)
{
    avr_cycle_count_t end = avr->cycle + 16000u * (avr_cycle_count_t)ms;
    while (avr->cycle < end) {
        int state = avr_run(avr);
        assert(state != cpu_Done && state != cpu_Crashed);
    }
}

static void check(const struct console *console, const char *basic, const char *pascal)
{
    if (strcmp(console->text, basic) && strcmp(console->text, pascal)) {
        fprintf(stderr, "Unexpected PIR UART output: %s\n", console->text);
        assert(0);
    }
}

int main(int argc, char **argv)
{
    struct console console = {0};
    ihex_chunk_p chunks = NULL;
    avr_irq_t *input, *uart;
    avr_t *avr;
    uint32_t flags = 0;
    int count, i;
    if (argc != 2) {
        fputs("Usage: uno-kit-pir-native PATH_TO_FIRMWARE.hex\n", stderr);
        return 2;
    }
    count = read_ihex_chunks(argv[1], &chunks);
    assert(count > 0);
    avr = avr_make_mcu_by_name("atmega328p");
    assert(avr && avr_init(avr) == 0);
    avr->frequency = 16000000;
    for (i = 0; i < count; ++i) avr_loadcode(avr, chunks[i].data, chunks[i].size, chunks[i].baseaddr);
    free_ihex_chunks(chunks);
    avr_ioctl(avr, AVR_IOCTL_UART_SET_FLAGS('0'), &flags);
    uart = avr_io_getirq(avr, AVR_IOCTL_UART_GETIRQ('0'), UART_IRQ_OUTPUT);
    input = avr_io_getirq(avr, AVR_IOCTL_IOPORT_GETIRQ('D'), IOPORT_IRQ_PIN7);
    assert(uart && input);
    avr_irq_register_notify(uart, output, &console);
    avr_raise_irq(input, 0);
    run_ms(avr, 220);
    avr_raise_irq(input, 1);
    run_ms(avr, 220);
    avr_raise_irq(input, 0);
    run_ms(avr, 220);
    avr_raise_irq(input, 1);
    run_ms(avr, 220);
    assert(console.length == 0);
    run_ms(avr, 220);
    check(&console, "READY 1\n", "R 1\n");
    avr_raise_irq(input, 0);
    run_ms(avr, 120);
    avr_raise_irq(input, 1);
    run_ms(avr, 220);
    avr_raise_irq(input, 0);
    run_ms(avr, 120);
    check(&console, "READY 1\nEND\nSTART\nEND\n", "R 1\nE 2\nE 1\nE 2\n");
    avr_terminate(avr);
    return 0;
}

/* SPDX-License-Identifier: MIT */
/* Replay the Uno sound example with independent A0 and D3 signals. */
#include <assert.h>
#include <stdint.h>
#include <stdio.h>

#include <avr_adc.h>
#include <avr_ioport.h>
#include <avr_uart.h>
#include <sim_avr.h>
#include <sim_hex.h>
#include <sim_io.h>
#include <sim_irq.h>

struct replay {
    avr_irq_t *analog, *digital;
    unsigned int conversions, rows, length;
    char line[48];
};

static void sample(struct avr_irq_t *irq, uint32_t value, void *context)
{
    static const unsigned int millivolts[4][4] = {
        {2500, 2510, 2480, 2500},
        {1500, 3500, 2000, 3000},
        {2500, 2700, 2600, 2500},
        {2000, 2020, 1980, 2000}
    };
    struct replay *replay = context;
    unsigned int index, window;
    (void)irq;
    (void)value;
    /* The driver discards the first conversion after selecting A0. */
    index = replay->conversions ? replay->conversions - 1 : 0;
    replay->conversions++;
    window = index / 16;
    if (window > 3) window = 3;
    avr_raise_irq(replay->analog, millivolts[window][index % 4]);
    avr_raise_irq(replay->digital, window >= 2);
}

static void output(struct avr_irq_t *irq, uint32_t byte, void *context)
{
    static const int events[] = {1, 2, 1, 3};
    static const int minimum[] = {5, 407, 39, 7};
    static const int maximum[] = {8, 412, 43, 10};
    static const int active[] = {0, 1, 1, 0};
    struct replay *replay = context;
    int event, peak, alarm, digital;
    unsigned int row = replay->rows;
    (void)irq;
    if (byte == '\r') return;
    if (byte != '\n') {
        assert(replay->length < sizeof replay->line - 1);
        replay->line[replay->length++] = (char)byte;
        return;
    }
    replay->line[replay->length] = '\0';
    if (sscanf(replay->line, "%d %d %d %d", &event, &peak, &alarm, &digital) != 4 ||
        event != events[row] || peak < minimum[row] || peak > maximum[row] ||
        alarm != active[row] || digital != (row >= 2)) {
        fprintf(stderr, "Unexpected sound UART row %u: %s\n", row + 1, replay->line);
        assert(0);
    }
    replay->rows++;
    replay->length = 0;
}

int main(int argc, char **argv)
{
    struct replay replay = {0};
    ihex_chunk_p chunks = NULL;
    avr_irq_t *trigger, *uart;
    avr_t *avr;
    uint32_t flags = 0;
    int count, i;

    if (argc != 2) {
        fputs("Usage: uno-kit-sound-native PATH_TO_FIRMWARE.hex\n", stderr);
        return 2;
    }
    count = read_ihex_chunks(argv[1], &chunks);
    assert(count > 0);
    avr = avr_make_mcu_by_name("atmega328p");
    assert(avr && avr_init(avr) == 0);
    avr->frequency = 16000000;
    avr->vcc = avr->avcc = avr->aref = 5000;
    for (i = 0; i < count; ++i) avr_loadcode(avr, chunks[i].data, chunks[i].size, chunks[i].baseaddr);
    free_ihex_chunks(chunks);

    replay.analog = avr_io_getirq(avr, AVR_IOCTL_ADC_GETIRQ, ADC_IRQ_ADC0);
    replay.digital = avr_io_getirq(avr, AVR_IOCTL_IOPORT_GETIRQ('D'), IOPORT_IRQ_PIN3);
    trigger = avr_io_getirq(avr, AVR_IOCTL_ADC_GETIRQ, ADC_IRQ_OUT_TRIGGER);
    uart = avr_io_getirq(avr, AVR_IOCTL_UART_GETIRQ('0'), UART_IRQ_OUTPUT);
    assert(replay.analog && replay.digital && trigger && uart);
    avr_ioctl(avr, AVR_IOCTL_UART_SET_FLAGS('0'), &flags);
    avr_irq_register_notify(trigger, sample, &replay);
    avr_irq_register_notify(uart, output, &replay);

    while (replay.rows < 4 && avr->cycle < 16000000) {
        int state = avr_run(avr);
        assert(state != cpu_Done && state != cpu_Crashed);
    }
    assert(replay.rows == 4);
    avr_terminate(avr);
    return 0;
}

/* SPDX-License-Identifier: MIT */
#include "crisp/nrf24.h"

enum {
    CONFIG = 0x00, EN_AA = 0x01, EN_RXADDR = 0x02, SETUP_AW = 0x03,
    SETUP_RETR = 0x04,
    RF_CH = 0x05, RF_SETUP = 0x06, STATUS = 0x07, RX_ADDR_P0 = 0x0a,
    TX_ADDR = 0x10, RX_PW_P0 = 0x11, FIFO_STATUS = 0x17,
    DYNPD = 0x1c, FEATURE = 0x1d,
    R_RX_PL_WID = 0x60, EN_DPL = 0x04,
    R_RX_PAYLOAD = 0x61, W_TX_PAYLOAD = 0xa0, W_TX_NO_ACK = 0xb0, FLUSH_TX = 0xe1, FLUSH_RX = 0xe2,
    NOP = 0xff, RX_DR = 0x40, TX_DS = 0x20, MAX_RT = 0x10,
    CRC16 = 0x0c, POWER_UP = 0x02, PRIM_RX = 0x01, LIMIT = 32
};

static int ready(struct crisp_nrf24 *radio)
{
    return radio && radio->payload_size && radio->spi.transfer &&
        radio->ce && radio->delay_us;
}

static int xfer(struct crisp_nrf24 *radio, const unsigned char *tx,
                unsigned char *rx, int size)
{
    return radio->spi.transfer(radio->spi.context, tx, rx, size) ? -2 : 0;
}

static int select_ce(struct crisp_nrf24 *radio, int level)
{
    return radio->ce(radio->spi.context, level) ? -2 : 0;
}

static void wait_us(struct crisp_nrf24 *radio, unsigned int us)
{
    radio->delay_us(radio->spi.context, us);
}

static int command(struct crisp_nrf24 *radio, unsigned char byte)
{
    return xfer(radio, &byte, 0, 1);
}

static int write_bytes(struct crisp_nrf24 *radio, int opcode,
                       const unsigned char *data, int size)
{
    unsigned char frame[LIMIT + 1];
    int i;
    frame[0] = (unsigned char)opcode;
    for (i = 0; i < size; ++i) frame[i + 1] = data[i];
    return xfer(radio, frame, 0, size + 1);
}

static int write_reg(struct crisp_nrf24 *radio, int reg, unsigned char value)
{
    return write_bytes(radio, 0x20 | reg, &value, 1);
}

static int read_reg(struct crisp_nrf24 *radio, unsigned char reg, unsigned char *value)
{
    unsigned char frame[2], response[2];
    frame[0] = reg;
    frame[1] = NOP;
    if (xfer(radio, frame, response, 2)) return -2;
    *value = response[1];
    return 0;
}

int crisp_nrf24_init(struct crisp_nrf24 *radio, int channel,
                    const unsigned char address[5], int payload_size)
{
    unsigned char actual_channel, address_width;
    if (!radio) return -1;
    radio->payload_size = 0;
    radio->listening = 0;
    radio->dynamic_payloads = 0;
    if (!radio->spi.transfer || !radio->ce || !radio->delay_us || !address ||
            channel < 0 || channel > 125 || payload_size < 1 || payload_size > LIMIT)
        return -1;
    if (select_ce(radio, 0)) return -2;

    /* For clients that start the MCU at the same time as the radio. */
    wait_us(radio, 60000u);
    wait_us(radio, 40000u);
    if (write_reg(radio, CONFIG, CRC16) ||
            write_reg(radio, EN_AA, 0) ||
            write_reg(radio, SETUP_RETR, 0) ||
            write_reg(radio, EN_RXADDR, 1) ||
            write_reg(radio, SETUP_AW, 3) ||
            write_reg(radio, RF_CH, (unsigned char)channel) ||
            write_reg(radio, RF_SETUP, 0x06) ||
            write_bytes(radio, 0x20 | RX_ADDR_P0, address, 5) ||
            write_bytes(radio, 0x20 | TX_ADDR, address, 5) ||
            write_reg(radio, RX_PW_P0, (unsigned char)payload_size) ||
            write_reg(radio, FEATURE, 0) || write_reg(radio, DYNPD, 0) ||
            command(radio, FLUSH_TX) || command(radio, FLUSH_RX) ||
            write_reg(radio, STATUS, RX_DR | TX_DS | MAX_RT) ||
            write_reg(radio, CONFIG, CRC16 | POWER_UP) ||
            read_reg(radio, RF_CH, &actual_channel) || actual_channel != channel ||
            read_reg(radio, SETUP_AW, &address_width) || address_width != 3)
        return -2;
    wait_us(radio, 5000);
    radio->payload_size = (unsigned char)payload_size;
    return 0;
}

int crisp_nrf24_set_auto_ack(struct crisp_nrf24 *radio, int enabled, int retries, int delay_us)
{
    unsigned char actual;
    unsigned char setup;
    if (!ready(radio) || radio->listening || enabled < 0 || enabled > 1 ||
            (!enabled && radio->dynamic_payloads) ||
            retries < 0 || retries > 15 || delay_us < 250 || delay_us > 4000 || delay_us % 250)
        return -1;
    setup = enabled ? (unsigned char)(((delay_us / 250 - 1) << 4) | retries) : 0;
    if (write_reg(radio, SETUP_RETR, setup) || write_reg(radio, EN_AA, (unsigned char)enabled) ||
            read_reg(radio, SETUP_RETR, &actual) || actual != setup ||
            read_reg(radio, EN_AA, &actual) || actual != enabled) {
        radio->payload_size = 0;
        return -2;
    }
    return 0;
}

int crisp_nrf24_set_dynamic_payloads(struct crisp_nrf24 *radio, int enabled)
{
    unsigned char actual;
    const unsigned char feature = enabled ? EN_DPL : 0;
    if (!ready(radio) || radio->listening || enabled < 0 || enabled > 1) return -1;
    if (enabled == radio->dynamic_payloads) return 0;
    if (enabled) {
        if (read_reg(radio, EN_AA, &actual)) return -2;
        if (!(actual & 1)) return -1;
    }
    if (write_reg(radio, FEATURE, feature) || write_reg(radio, DYNPD, (unsigned char)enabled) ||
            read_reg(radio, FEATURE, &actual) || actual != feature ||
            read_reg(radio, DYNPD, &actual) || actual != enabled ||
            command(radio, FLUSH_TX) || command(radio, FLUSH_RX) ||
            write_reg(radio, STATUS, RX_DR | TX_DS | MAX_RT)) {
        radio->payload_size = 0;
        return -2;
    }
    radio->dynamic_payloads = (unsigned char)enabled;
    return 0;
}

int crisp_nrf24_listen(struct crisp_nrf24 *radio, int enabled)
{
    if (!ready(radio)) return -1;
    if (select_ce(radio, 0) ||
            write_reg(radio, CONFIG, (unsigned char)(CRC16 | POWER_UP | (enabled ? PRIM_RX : 0))) ||
            (enabled && select_ce(radio, 1))) {
        radio->payload_size = 0;
        return -2;
    }
    radio->listening = (unsigned char)!!enabled;
    wait_us(radio, 150);
    return 0;
}

static int send_payload(struct crisp_nrf24 *radio, const unsigned char *payload, int size, int opcode)
{
    unsigned char nop = NOP, flags, retry_setup, rf_setup;
    int i, polls;
    if (!ready(radio) || radio->listening || !payload || size < 1 || size > LIMIT ||
            (!radio->dynamic_payloads && size != radio->payload_size))
        return -1;
    retry_setup = 0;
    if (opcode == W_TX_NO_ACK) {
        if (read_reg(radio, FEATURE, &flags)) return -2;
        if (!(flags & 1)) return -1;
    } else if (read_reg(radio, SETUP_RETR, &retry_setup)) return -2;
    if (read_reg(radio, RF_SETUP, &rf_setup)) return -2;
    if (command(radio, FLUSH_TX) || write_reg(radio, STATUS, TX_DS | MAX_RT) ||
            write_bytes(radio, opcode, payload, size) || select_ce(radio, 1))
        return -2;
    wait_us(radio, 15);
    if (select_ce(radio, 0)) return -2;
    /* Each retry adds ARD and room for the packet and ACK turnaround.
     * Count 250 us polls to avoid overflowing a 16-bit microsecond total. */
    polls = 20 + (retry_setup & 15) * ((retry_setup >> 4) + 3);
    if (rf_setup & 0x20) polls += 6 * (retry_setup & 15);
    for (i = 0; i < polls; ++i) {
        wait_us(radio, 250);
        if (xfer(radio, &nop, &flags, 1)) return -2;
        if (flags & MAX_RT) return command(radio, FLUSH_TX) ? -2 : -4;
        if (flags & TX_DS) return write_reg(radio, STATUS, TX_DS);
    }
    return command(radio, FLUSH_TX) ? -2 : -3;
}

int crisp_nrf24_send(struct crisp_nrf24 *radio, const unsigned char *payload, int size)
{
    return send_payload(radio, payload, size, W_TX_PAYLOAD);
}

int crisp_nrf24_send_no_ack(struct crisp_nrf24 *radio, const unsigned char *payload, int size)
{
    return send_payload(radio, payload, size, W_TX_NO_ACK);
}

static int read_payload(struct crisp_nrf24 *radio, unsigned char *payload, int size)
{
    unsigned char tx[LIMIT + 1], rx[LIMIT + 1];
    int i;
    tx[0] = R_RX_PAYLOAD;
    for (i = 1; i <= size; ++i) tx[i] = NOP;
    if (xfer(radio, tx, rx, size + 1) || write_reg(radio, STATUS, RX_DR))
        return -2;
    for (i = 0; i < size; ++i) payload[i] = rx[i + 1];
    return 1;
}

int crisp_nrf24_receive(struct crisp_nrf24 *radio, unsigned char *payload, int size)
{
    unsigned char fifo;
    if (!ready(radio) || !radio->listening || radio->dynamic_payloads ||
            !payload || size != radio->payload_size)
        return -1;
    if (read_reg(radio, FIFO_STATUS, &fifo)) return -2;
    return (fifo & 1) ? 0 : read_payload(radio, payload, size);
}

int crisp_nrf24_receive_dynamic(struct crisp_nrf24 *radio, unsigned char *payload, int capacity)
{
    unsigned char fifo, width;
    if (!ready(radio) || !radio->listening || !radio->dynamic_payloads || !payload || capacity < 1)
        return -1;
    if (read_reg(radio, FIFO_STATUS, &fifo)) return -2;
    if (fifo & 1) return 0;
    if (read_reg(radio, R_RX_PL_WID, &width)) return -2;
    if (!width || width > LIMIT) {
        if (command(radio, FLUSH_RX) || write_reg(radio, STATUS, RX_DR)) return -2;
        return -6;
    }
    if (width > capacity) return -5;
    return read_payload(radio, payload, width) == 1 ? width : -2;
}

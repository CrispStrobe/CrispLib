/* SPDX-License-Identifier: MIT */
#include "crisp/nrf24.h"
#ifdef CRISP_NRF24_ACK_QUEUE
#define CRISP_NRF24_ACK_LEGACY
#endif

#if !defined(CRISP_NRF24_ACK_NETWORK) && (!defined(CRISP_NRF24_ACK_LEGACY) || defined(CRISP_NRF24_ACK_QUEUE))
#define CRISP_NRF24_HAS_QUEUE
#endif

enum {
    CONFIG = 0x00, EN_AA = 0x01, EN_RXADDR = 0x02, SETUP_AW = 0x03,
    SETUP_RETR = 0x04,
    RF_CH = 0x05, RF_SETUP = 0x06, STATUS = 0x07, RX_ADDR_P0 = 0x0a,
    TX_ADDR = 0x10, RX_PW_P0 = 0x11, FIFO_STATUS = 0x17,
    DYNPD = 0x1c, FEATURE = 0x1d,
    R_RX_PL_WID = 0x60, EN_DPL = 0x04, EN_ACK_PAY = 2, EN_DYN_ACK = 1, W_ACK_PAY = 0xa8,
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
    int i;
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
    radio->address_width = 5;
    radio->reading_pipes = 1;
    for (i = 0; i < 5; ++i) radio->tx_address[i] = radio->rx0_address[i] = address[i];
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

#ifndef CRISP_NRF24_ACK_NETWORK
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

#endif

#ifndef CRISP_NRF24_ACK_LEGACY
int crisp_nrf24_address_width(struct crisp_nrf24 *radio, int width)
{
    if (!ready(radio) || radio->listening || width < 3 || width > 5) return -1;
    if (write_reg(radio, SETUP_AW, (unsigned char)(width - 2))) return -2;
    radio->address_width = (unsigned char)width;
    return 0;
}

int crisp_nrf24_open_tx(struct crisp_nrf24 *radio, const unsigned char *address)
{
    int i;
    if (!ready(radio) || radio->listening || !address) return -1;
    if (write_bytes(radio, 0x20 | TX_ADDR, address, radio->address_width) ||
            write_bytes(radio, 0x20 | RX_ADDR_P0, address, radio->address_width)) {
        radio->payload_size = 0;
        return -2;
    }
    for (i = 0; i < radio->address_width; ++i) radio->tx_address[i] = address[i];
    return 0;
}

int crisp_nrf24_open_rx(struct crisp_nrf24 *radio, int pipe, const unsigned char *address)
{
    int i;
    if (!ready(radio) || radio->listening || pipe < 0 || pipe > 5 || !address) return -1;
    if (write_reg(radio, RX_PW_P0 + pipe, radio->payload_size) ||
            (pipe && write_bytes(radio, 0x20 | (RX_ADDR_P0 + pipe), address,
                                pipe == 1 ? radio->address_width : 1)))
        return -2;
    if (pipe == 0) {
        for (i = 0; i < radio->address_width; ++i) radio->rx0_address[i] = address[i];
    }
    radio->reading_pipes |= 1 << pipe;
    return 0;
}

int crisp_nrf24_close_rx(struct crisp_nrf24 *radio, int pipe)
{
    if (!ready(radio) || radio->listening || pipe < 0 || pipe > 5) return -1;
    radio->reading_pipes &= (unsigned char)~(1 << pipe);
    return 0;
}

int crisp_nrf24_set_rf(struct crisp_nrf24 *radio, int rate, int power, int crc)
{
    unsigned char config;
    int speed;
    if (!ready(radio) || radio->listening || power < 0 || power > 3 ||
            (rate != 250 && rate != 1000 && rate != 2000) ||
            (crc != 0 && crc != 8 && crc != 16))
        return -1;
    if (read_reg(radio, CONFIG, &config)) return -2;
    speed = rate == 250 ? 0x20 : (rate == 2000 ? 8 : 0);
    config = (unsigned char)((config & ~CRC16) | (crc == 16 ? CRC16 : crc));
    if (write_reg(radio, RF_SETUP, (unsigned char)(speed | (power << 1))) ||
            write_reg(radio, CONFIG, config)) {
        radio->payload_size = 0;
        return -2;
    }
    return 0;
}

int crisp_nrf24_network_ack(struct crisp_nrf24 *radio, int ack_mask, int dynamic_mask,
                            int ack_payload, int no_ack)
{
    unsigned char actual, feature;
    if (!ready(radio) || radio->listening || ack_mask < 0 || ack_mask > 63 ||
            dynamic_mask < 0 || dynamic_mask > 63 || (dynamic_mask & ~ack_mask) ||
            ack_payload < 0 || ack_payload > 1 || no_ack < 0 || no_ack > 1 ||
            (ack_payload && !dynamic_mask))
        return -1;
    feature = (unsigned char)((dynamic_mask ? EN_DPL : 0) |
        (ack_payload ? EN_ACK_PAY : 0) | (no_ack ? EN_DYN_ACK : 0));
    if (write_reg(radio, EN_AA, (unsigned char)ack_mask) || write_reg(radio, FEATURE, feature) ||
            write_reg(radio, DYNPD, (unsigned char)dynamic_mask) ||
            read_reg(radio, FEATURE, &actual) || actual != feature ||
            read_reg(radio, DYNPD, &actual) || actual != dynamic_mask ||
            command(radio, FLUSH_TX) || command(radio, FLUSH_RX) ||
            write_reg(radio, STATUS, RX_DR | TX_DS | MAX_RT)) {
        radio->payload_size = 0;
        return -2;
    }
    radio->dynamic_payloads = (unsigned char)(dynamic_mask & 1);
    return 0;
}

int crisp_nrf24_write_ack(struct crisp_nrf24 *radio, int pipe, const unsigned char *payload, int size)
{
    unsigned char feature, dynamic, fifo;
    if (!ready(radio) || !payload || pipe < 0 || pipe > 5 || size < 1 || size > LIMIT) return -1;
    if (read_reg(radio, FEATURE, &feature) || read_reg(radio, DYNPD, &dynamic) ||
            read_reg(radio, FIFO_STATUS, &fifo))
        return -2;
    if (!(feature & EN_ACK_PAY) || !(dynamic & (1 << pipe)) ||
            !(radio->reading_pipes & (1 << pipe)))
        return -1;
    if (fifo & 0x20) return -7;
    return write_bytes(radio, W_ACK_PAY | pipe, payload, size);
}

#endif

int crisp_nrf24_listen(struct crisp_nrf24 *radio, int enabled)
{
    unsigned char config, feature;
    const unsigned char *address;
    if (!ready(radio)) return -1;
    address = enabled ? radio->rx0_address : radio->tx_address;
    if (select_ce(radio, 0) || read_reg(radio, CONFIG, &config) ||
            read_reg(radio, FEATURE, &feature) ||
            (!enabled && radio->listening && (feature & EN_ACK_PAY) && command(radio, FLUSH_TX)) ||
            write_bytes(radio, 0x20 | RX_ADDR_P0, address, radio->address_width) ||
            write_reg(radio, EN_RXADDR, enabled ? radio->reading_pipes : radio->reading_pipes | 1) ||
            write_reg(radio, CONFIG, (unsigned char)((config & ~PRIM_RX) | (enabled ? PRIM_RX : 0))) ||
            (enabled && select_ce(radio, 1))) {
        radio->payload_size = 0;
        return -2;
    }
    radio->listening = (unsigned char)!!enabled;
    wait_us(radio, 150);
    return 0;
}

#ifdef CRISP_NRF24_HAS_QUEUE
int crisp_nrf24_queue(struct crisp_nrf24 *radio, const unsigned char *payload, int size, int no_ack)
{
    unsigned char fifo;
    if (!ready(radio) || radio->listening || !payload || size < 1 || size > LIMIT ||
            (!radio->dynamic_payloads && size != radio->payload_size) || no_ack < 0 || no_ack > 1)
        return -1;
    if (no_ack) {
        if (read_reg(radio, FEATURE, &fifo)) return -2;
        if (!(fifo & EN_DYN_ACK)) return -1;
    }
    if (read_reg(radio, FIFO_STATUS, &fifo)) return -2;
    if (fifo & 0x20) return -7;
    return write_bytes(radio, no_ack ? W_TX_NO_ACK : W_TX_PAYLOAD, payload, size);
}

int crisp_nrf24_start_tx(struct crisp_nrf24 *radio)
{
    unsigned char fifo;
    if (!ready(radio) || radio->listening) return -1;
    if (read_reg(radio, FIFO_STATUS, &fifo)) return -2;
    if (select_ce(radio, 0) || write_reg(radio, STATUS, TX_DS | MAX_RT) ||
            (!(fifo & 0x10) && select_ce(radio, 1)))
        return -2;
    return 0;
}

int crisp_nrf24_tx_status(struct crisp_nrf24 *radio)
{
    unsigned char nop = NOP, flags, fifo;
    if (!ready(radio) || radio->listening) return -1;
    if (xfer(radio, &nop, &flags, 1) || read_reg(radio, FIFO_STATUS, &fifo)) {
        select_ce(radio, 0);
        return -2;
    }
    if ((flags & MAX_RT) || (fifo & 0x10)) {
        if (select_ce(radio, 0)) return -2;
        if (flags & MAX_RT) return -4;
        return 1;
    }
    return 0;
}

int crisp_nrf24_abort_tx(struct crisp_nrf24 *radio)
{
    if (!ready(radio) || radio->listening) return -1;
    if (select_ce(radio, 0) || command(radio, FLUSH_TX) ||
            write_reg(radio, STATUS, TX_DS | MAX_RT))
        return -2;
    return 0;
}
#endif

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
#ifdef CRISP_NRF24_HAS_QUEUE
    if (select_ce(radio, 0)) return -2;
#endif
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

#ifndef CRISP_NRF24_ACK_LEGACY
int crisp_nrf24_send_no_ack(struct crisp_nrf24 *radio, const unsigned char *payload, int size)
{
    return send_payload(radio, payload, size, W_TX_NO_ACK);
}

#endif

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

#ifndef CRISP_NRF24_ACK_NETWORK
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

#endif

#ifndef CRISP_NRF24_ACK_LEGACY
int crisp_nrf24_receive_from(struct crisp_nrf24 *radio, unsigned char *payload, int capacity, int *pipe)
{
    unsigned char nop = NOP, flags, feature, dynamic, width;
    int incoming;
    if (!ready(radio) || !payload || capacity < 1) return -1;
    if (xfer(radio, &nop, &flags, 1)) return -2;
    incoming = (flags >> 1) & 7;
    if (incoming > 5) return 0;
    if (read_reg(radio, FEATURE, &feature) || read_reg(radio, DYNPD, &dynamic)) return -2;
    if (!radio->listening && !(feature & EN_ACK_PAY)) return 0;
    if (read_reg(radio, (dynamic & (1 << incoming)) ? R_RX_PL_WID : RX_PW_P0 + incoming, &width))
        return -2;
    if (!width || width > LIMIT) {
        if (command(radio, FLUSH_RX) || write_reg(radio, STATUS, RX_DR)) return -2;
        return -6;
    }
    if (width > capacity) return -5;
    if (read_payload(radio, payload, width) != 1) return -2;
    if (pipe) *pipe = incoming;
    return width;
}
#endif

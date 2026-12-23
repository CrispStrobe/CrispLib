/* SPDX-License-Identifier: MIT */
#include <crisp/nrf24.h>

/* 50 us apart. The slowest legal setting needs 83 ms: 16 transmissions of
 * 1.5 ms at 250 kbps, and 15 retry delays of 4 ms. */
#define NRF24_POLL_LIMIT 2000

static int radio_valid(const struct crisp_nrf24_radio *radio)
{
    return radio != 0 && radio->spi.transfer != 0 && radio->set_ce != 0;
}

static int spi_xfer(const struct crisp_nrf24_radio *radio,
    const unsigned char *tx, unsigned char *rx, int count)
{
    return radio->spi.transfer(radio->spi.context, tx, rx, count);
}

static int write_reg_bytes(const struct crisp_nrf24_radio *radio, int reg,
    const unsigned char *data, int len)
{
    unsigned char tx[6];
    int i;
    if (!radio_valid(radio) || reg < 0 || reg > 0x1F || !data || len < 1 || len > 5)
        return -1;
    tx[0] = (unsigned char)(CRISP_NRF24_CMD_W_REGISTER | (reg & 0x1F));
    for (i = 0; i < len; ++i)
        tx[i + 1] = data[i];
    return spi_xfer(radio, tx, 0, len + 1);
}

static int update_feature_reg(struct crisp_nrf24_radio *radio)
{
    int feat = 0;
    if (radio->dyn_ack)
        feat |= CRISP_NRF24_FEATURE_EN_DYN_ACK;
    if (radio->ack_payload)
        feat |= CRISP_NRF24_FEATURE_EN_ACK_PAY;
    if (radio->dyn_payload)
        feat |= CRISP_NRF24_FEATURE_EN_DPL;
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_FEATURE, feat);
}

int crisp_nrf24_read_reg(const struct crisp_nrf24_radio *radio, int reg, unsigned char *value)
{
    unsigned char tx[2], rx[2];
    int status;
    if (!radio_valid(radio) || reg < 0 || reg > 0x1F || !value)
        return -1;
    tx[0] = (unsigned char)(CRISP_NRF24_CMD_R_REGISTER | (reg & 0x1F));
    tx[1] = CRISP_NRF24_CMD_NOP;
    status = spi_xfer(radio, tx, rx, 2);
    if (status)
        return status;
    *value = rx[1];
    return 0;
}

int crisp_nrf24_write_reg(const struct crisp_nrf24_radio *radio, int reg, int value)
{
    unsigned char tx[2];
    if (!radio_valid(radio) || reg < 0 || reg > 0x1F || value < 0 || value > 255)
        return -1;
    tx[0] = (unsigned char)(CRISP_NRF24_CMD_W_REGISTER | (reg & 0x1F));
    tx[1] = (unsigned char)value;
    return spi_xfer(radio, tx, 0, 2);
}

int crisp_nrf24_status(const struct crisp_nrf24_radio *radio)
{
    unsigned char tx = CRISP_NRF24_CMD_NOP;
    unsigned char rx = 0;
    int status;
    if (!radio_valid(radio))
        return -1;
    status = spi_xfer(radio, &tx, &rx, 1);
    return status ? status : (int)rx;
}

int crisp_nrf24_flush_tx(const struct crisp_nrf24_radio *radio)
{
    unsigned char cmd = CRISP_NRF24_CMD_FLUSH_TX;
    if (!radio_valid(radio))
        return -1;
    return spi_xfer(radio, &cmd, 0, 1);
}

int crisp_nrf24_flush_rx(const struct crisp_nrf24_radio *radio)
{
    unsigned char cmd = CRISP_NRF24_CMD_FLUSH_RX;
    if (!radio_valid(radio))
        return -1;
    return spi_xfer(radio, &cmd, 0, 1);
}

int crisp_nrf24_init(struct crisp_nrf24_radio *radio, int channel, int payload_size)
{
    int status;
    if (!radio_valid(radio) || channel < 0 || channel > CRISP_NRF24_MAX_CHANNEL ||
        payload_size < 1 || payload_size > CRISP_NRF24_MAX_PAYLOAD)
        return -1;

    radio->config = (unsigned char)(CRISP_NRF24_CONFIG_EN_CRC | CRISP_NRF24_CONFIG_PWR_UP);
    radio->channel = (unsigned char)channel;
    radio->addr_width = 5;
    radio->payload_size = (unsigned char)payload_size;
    radio->dyn_payload = 0;
    radio->ack_payload = 0;
    radio->dyn_ack = 0;

    status = radio->set_ce(radio->ce_context, 0);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_SETUP_AW, 0x03);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_SETUP_RETR, 0x15);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_RF_CH, channel);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_RF_SETUP, 0x0E);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_EN_AA, 0x3F);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_EN_RXADDR, 0x03);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_DYNPD, 0x00);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_FEATURE, 0x00);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_STATUS,
        CRISP_NRF24_STATUS_RX_DR | CRISP_NRF24_STATUS_TX_DS | CRISP_NRF24_STATUS_MAX_RT);
    if (status)
        return status;
    status = crisp_nrf24_flush_tx(radio);
    if (status)
        return status;
    status = crisp_nrf24_flush_rx(radio);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_CONFIG, radio->config);
    if (status)
        return status;
    if (radio->delay_us)
        radio->delay_us(radio->ce_context, 1500);
    return 0;
}

int crisp_nrf24_set_channel(struct crisp_nrf24_radio *radio, int channel)
{
    int status;
    if (!radio_valid(radio) || channel < 0 || channel > CRISP_NRF24_MAX_CHANNEL)
        return -1;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_RF_CH, channel);
    if (!status)
        radio->channel = (unsigned char)channel;
    return status;
}

int crisp_nrf24_set_address_width(struct crisp_nrf24_radio *radio, int width)
{
    int status;
    if (!radio_valid(radio) || width < 3 || width > 5)
        return -1;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_SETUP_AW, width - 2);
    if (!status)
        radio->addr_width = (unsigned char)width;
    return status;
}

int crisp_nrf24_set_retries(const struct crisp_nrf24_radio *radio, int delay, int count)
{
    if (!radio_valid(radio) || delay < 0 || delay > 15 || count < 0 || count > 15)
        return -1;
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_SETUP_RETR, (delay << 4) | count);
}

int crisp_nrf24_set_auto_ack(const struct crisp_nrf24_radio *radio, int pipe_mask)
{
    if (!radio_valid(radio) || pipe_mask < 0 || pipe_mask > 0x3F)
        return -1;
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_EN_AA, pipe_mask);
}

int crisp_nrf24_enable_dynamic_payloads(struct crisp_nrf24_radio *radio, int enable)
{
    int status;
    if (!radio_valid(radio))
        return -1;
    radio->dyn_payload = (unsigned char)(enable ? 1 : 0);
    status = update_feature_reg(radio);
    if (status)
        return status;
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_DYNPD, enable ? 0x3F : 0x00);
}

int crisp_nrf24_enable_ack_payload(struct crisp_nrf24_radio *radio, int enable)
{
    int status;
    if (!radio_valid(radio))
        return -1;
    radio->ack_payload = (unsigned char)(enable ? 1 : 0);
    if (enable)
        radio->dyn_payload = 1;
    status = update_feature_reg(radio);
    if (status)
        return status;
    if (enable) {
        unsigned char dynpd = 0;
        status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_DYNPD, &dynpd);
        if (status)
            return status;
        return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_DYNPD, (int)(dynpd | 0x03));
    }
    return 0;
}

int crisp_nrf24_enable_dynamic_ack(struct crisp_nrf24_radio *radio, int enable)
{
    if (!radio_valid(radio))
        return -1;
    radio->dyn_ack = (unsigned char)(enable ? 1 : 0);
    return update_feature_reg(radio);
}

int crisp_nrf24_power_down(struct crisp_nrf24_radio *radio)
{
    int status;
    if (!radio_valid(radio))
        return -1;
    status = radio->set_ce(radio->ce_context, 0);
    if (status)
        return status;
    radio->config = (unsigned char)(radio->config & ~CRISP_NRF24_CONFIG_PWR_UP);
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_CONFIG, radio->config);
}

int crisp_nrf24_power_up(struct crisp_nrf24_radio *radio)
{
    int status;
    if (!radio_valid(radio))
        return -1;
    radio->config = (unsigned char)(radio->config | CRISP_NRF24_CONFIG_PWR_UP);
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_CONFIG, radio->config);
    if (!status && radio->delay_us)
        radio->delay_us(radio->ce_context, 1500);
    return status;
}

int crisp_nrf24_open_tx_pipe(struct crisp_nrf24_radio *radio, const unsigned char *addr)
{
    int status;
    int width;
    if (!radio_valid(radio) || !addr)
        return -1;
    width = (radio->addr_width >= 3 && radio->addr_width <= 5) ? (int)radio->addr_width : 5;
    status = write_reg_bytes(radio, CRISP_NRF24_REG_TX_ADDR, addr, width);
    if (status)
        return status;
    /* Pipe 0 receives auto-ACK packets matching TX_ADDR. */
    status = write_reg_bytes(radio, CRISP_NRF24_REG_RX_ADDR_P0, addr, width);
    if (status)
        return status;
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_RX_PW_P0, radio->payload_size);
}

int crisp_nrf24_open_rx_pipe(struct crisp_nrf24_radio *radio, int pipe, const unsigned char *addr)
{
    unsigned char en_rx = 0;
    unsigned char dynpd = 0;
    int status;
    int width;
    if (!radio_valid(radio) || !addr || pipe < 0 || pipe > 5)
        return -1;
    width = (radio->addr_width >= 3 && radio->addr_width <= 5) ? (int)radio->addr_width : 5;
    if (pipe <= 1)
        status = write_reg_bytes(radio, CRISP_NRF24_REG_RX_ADDR_P0 + pipe, addr, width);
    else
        status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_RX_ADDR_P0 + pipe, addr[0]);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_RX_PW_P0 + pipe, radio->payload_size);
    if (status)
        return status;
    status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_EN_RXADDR, &en_rx);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_EN_RXADDR, (int)(en_rx | (1 << pipe)));
    if (status)
        return status;
    if (radio->dyn_payload) {
        status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_DYNPD, &dynpd);
        if (status)
            return status;
        status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_DYNPD, (int)(dynpd | (1 << pipe)));
        if (status)
            return status;
    }
    return 0;
}

int crisp_nrf24_start_listening(struct crisp_nrf24_radio *radio)
{
    int status;
    if (!radio_valid(radio))
        return -1;
    radio->config = (unsigned char)(radio->config | CRISP_NRF24_CONFIG_PWR_UP | CRISP_NRF24_CONFIG_PRIM_RX);
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_CONFIG, radio->config);
    if (status)
        return status;
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_STATUS,
        CRISP_NRF24_STATUS_RX_DR | CRISP_NRF24_STATUS_TX_DS | CRISP_NRF24_STATUS_MAX_RT);
    if (status)
        return status;
    status = radio->set_ce(radio->ce_context, 1);
    if (!status && radio->delay_us)
        radio->delay_us(radio->ce_context, 130);
    return status;
}

int crisp_nrf24_stop_listening(struct crisp_nrf24_radio *radio)
{
    int status;
    if (!radio_valid(radio))
        return -1;
    status = radio->set_ce(radio->ce_context, 0);
    if (status)
        return status;
    radio->config = (unsigned char)(radio->config & ~CRISP_NRF24_CONFIG_PRIM_RX);
    return crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_CONFIG, radio->config);
}

static int send_packet(struct crisp_nrf24_radio *radio, unsigned char cmd,
    const unsigned char *payload, int len)
{
    unsigned char frame[1 + CRISP_NRF24_MAX_PAYLOAD];
    int status, st, i, polls;
    int wire_len;

    if (!radio_valid(radio) || !payload || len < 1 || len > CRISP_NRF24_MAX_PAYLOAD)
        return -1;

    wire_len = radio->dyn_payload ? len : (int)radio->payload_size;
    if (wire_len < len || wire_len > CRISP_NRF24_MAX_PAYLOAD)
        return -1;

    /* Ensure TX mode (CE low, PWR_UP=1, PRIM_RX=0). */
    status = radio->set_ce(radio->ce_context, 0);
    if (status)
        return status;
    if (cmd == CRISP_NRF24_CMD_W_TX_PAYLOAD_NOACK && !radio->dyn_ack) {
        status = crisp_nrf24_enable_dynamic_ack(radio, 1);
        if (status)
            return status;
    }
    radio->config = (unsigned char)((radio->config | CRISP_NRF24_CONFIG_PWR_UP) &
        ~CRISP_NRF24_CONFIG_PRIM_RX);
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_CONFIG, radio->config);
    if (status)
        return status;

    /* Clear previous TX status flags. */
    status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_STATUS,
        CRISP_NRF24_STATUS_TX_DS | CRISP_NRF24_STATUS_MAX_RT);
    if (status)
        return status;

    frame[0] = cmd;
    for (i = 0; i < len; ++i)
        frame[i + 1] = payload[i];
    for (; i < wire_len; ++i)
        frame[i + 1] = 0;

    status = spi_xfer(radio, frame, 0, wire_len + 1);
    if (status)
        return status;

    /* Pulse CE >= 10 us to trigger transmission. */
    status = radio->set_ce(radio->ce_context, 1);
    if (status)
        return status;
    if (radio->delay_us)
        radio->delay_us(radio->ce_context, 15);
    status = radio->set_ce(radio->ce_context, 0);
    if (status)
        return status;

    for (polls = 0; polls < NRF24_POLL_LIMIT; ++polls) {
        st = crisp_nrf24_status(radio);
        if (st < 0)
            return st;
        if (st & (CRISP_NRF24_STATUS_TX_DS | CRISP_NRF24_STATUS_MAX_RT)) {
            status = crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_STATUS,
                CRISP_NRF24_STATUS_TX_DS | CRISP_NRF24_STATUS_MAX_RT);
            if (status)
                return status;
            if (st & CRISP_NRF24_STATUS_MAX_RT) {
                (void)crisp_nrf24_flush_tx(radio);
                return -2;
            }
            return 0;
        }
        if (radio->delay_us)
            radio->delay_us(radio->ce_context, 50);
    }
    (void)crisp_nrf24_flush_tx(radio);
    return -1;
}

int crisp_nrf24_send(struct crisp_nrf24_radio *radio, const unsigned char *payload, int len)
{
    return send_packet(radio, CRISP_NRF24_CMD_W_TX_PAYLOAD, payload, len);
}

int crisp_nrf24_send_no_ack(struct crisp_nrf24_radio *radio, const unsigned char *payload, int len)
{
    return send_packet(radio, CRISP_NRF24_CMD_W_TX_PAYLOAD_NOACK, payload, len);
}

int crisp_nrf24_write_ack_payload(struct crisp_nrf24_radio *radio, int pipe,
    const unsigned char *payload, int len)
{
    unsigned char frame[1 + CRISP_NRF24_MAX_PAYLOAD];
    int i, status;
    if (!radio_valid(radio) || !payload || pipe < 0 || pipe > 5 ||
        len < 1 || len > CRISP_NRF24_MAX_PAYLOAD)
        return -1;
    if (!radio->ack_payload) {
        status = crisp_nrf24_enable_ack_payload(radio, 1);
        if (status)
            return status;
    }
    frame[0] = (unsigned char)(CRISP_NRF24_CMD_W_ACK_PAYLOAD | (pipe & 0x07));
    for (i = 0; i < len; ++i)
        frame[i + 1] = payload[i];
    return spi_xfer(radio, frame, 0, len + 1);
}

int crisp_nrf24_available(const struct crisp_nrf24_radio *radio, int *pipe_out)
{
    unsigned char fifo = 0;
    int status, st, pipe;
    if (!radio_valid(radio))
        return -1;
    status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_FIFO_STATUS, &fifo);
    if (status)
        return status;
    if (fifo & CRISP_NRF24_FIFO_RX_EMPTY)
        return 0;
    if (pipe_out) {
        st = crisp_nrf24_status(radio);
        if (st < 0)
            return st;
        pipe = (st >> 1) & 0x07;
        *pipe_out = (pipe <= 5) ? pipe : -1;
    }
    return 1;
}

int crisp_nrf24_read_payload_width(const struct crisp_nrf24_radio *radio)
{
    unsigned char tx[2], rx[2];
    int status;
    if (!radio_valid(radio))
        return -1;
    tx[0] = CRISP_NRF24_CMD_R_RX_PL_WID;
    tx[1] = CRISP_NRF24_CMD_NOP;
    status = spi_xfer(radio, tx, rx, 2);
    if (status)
        return status;
    if (rx[1] > CRISP_NRF24_MAX_PAYLOAD) {
        /* Datasheet: flush RX FIFO if R_RX_PL_WID > 32. */
        (void)crisp_nrf24_flush_rx(radio);
        return -2;
    }
    return (int)rx[1];
}

int crisp_nrf24_read(const struct crisp_nrf24_radio *radio, unsigned char *buf, int max_len)
{
    unsigned char tx[1 + CRISP_NRF24_MAX_PAYLOAD];
    unsigned char rx[1 + CRISP_NRF24_MAX_PAYLOAD];
    unsigned char fifo = 0;
    int width, copy_len, i, status;

    if (!radio_valid(radio) || !buf || max_len < 1)
        return -1;

    status = crisp_nrf24_available(radio, 0);
    if (status <= 0)
        return status;

    if (radio->dyn_payload || radio->ack_payload) {
        width = crisp_nrf24_read_payload_width(radio);
        if (width <= 0)
            return width;
    } else {
        width = (int)radio->payload_size;
        if (width < 1 || width > CRISP_NRF24_MAX_PAYLOAD)
            return -1;
    }

    tx[0] = CRISP_NRF24_CMD_R_RX_PAYLOAD;
    for (i = 0; i < width; ++i)
        tx[i + 1] = CRISP_NRF24_CMD_NOP;

    status = spi_xfer(radio, tx, rx, width + 1);
    if (status)
        return status;

    copy_len = (width < max_len) ? width : max_len;
    for (i = 0; i < copy_len; ++i)
        buf[i] = rx[i + 1];

    /* Clear RX_DR once the RX FIFO has drained. */
    status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_FIFO_STATUS, &fifo);
    if (!status && (fifo & CRISP_NRF24_FIFO_RX_EMPTY))
        (void)crisp_nrf24_write_reg(radio, CRISP_NRF24_REG_STATUS, CRISP_NRF24_STATUS_RX_DR);

    return copy_len;
}

int crisp_nrf24_carrier_detect(const struct crisp_nrf24_radio *radio)
{
    unsigned char rpd = 0;
    int status;
    if (!radio_valid(radio))
        return -1;
    status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_RPD, &rpd);
    return status ? status : (int)(rpd & 0x01);
}

int crisp_nrf24_observe_tx(const struct crisp_nrf24_radio *radio, int *plos_out, int *arc_out)
{
    unsigned char obs = 0;
    int status;
    if (!radio_valid(radio))
        return -1;
    status = crisp_nrf24_read_reg(radio, CRISP_NRF24_REG_OBSERVE_TX, &obs);
    if (status)
        return status;
    if (plos_out)
        *plos_out = (int)((obs >> 4) & 0x0F);
    if (arc_out)
        *arc_out = (int)(obs & 0x0F);
    return 0;
}

/* ---- Clean-room XN297 2.4 GHz packet framing helper ---- */

/* Standard XN297 PN7 whitening sequence (37 bytes covers 5-byte addr + 30-byte payload + 2-byte CRC). */
static const unsigned char xn297_scramble[37] = {
    0xE3, 0xB1, 0x4B, 0xEA, 0x85, 0xBC, 0xE5, 0x66,
    0x0D, 0xAE, 0x8C, 0x88, 0x12, 0x69, 0xEE, 0x1F,
    0xC7, 0x62, 0x97, 0xD5, 0x0B, 0x79, 0xCA, 0xCC,
    0x1B, 0x5D, 0x19, 0x10, 0x24, 0xD3, 0xDC, 0x3F,
    0x8E, 0xC5, 0x2F, 0xAA, 0x16
};

static unsigned char bit_reverse8(unsigned char b)
{
    unsigned char out = 0;
    int i;
    for (i = 0; i < 8; ++i) {
        out = (unsigned char)((out << 1) | (b & 1));
        b >>= 1;
    }
    return out;
}

/* CRC-16/CCITT over the bits as they are before scrambling, inverted. The
 * published drivers have the same CRC as one over the scrambled bits that
 * starts with 0xB5D2 and ends with a table lookup by frame length. */
static unsigned int xn297_crc16(const unsigned char *frame, int len)
{
    unsigned int crc = 0xFFFFU;
    int i, bit;
    for (i = 0; i < len; ++i) {
        crc ^= ((unsigned int)(frame[i] ^ xn297_scramble[i]) & 0xFFU) << 8;
        for (bit = 0; bit < 8; ++bit) {
            if (crc & 0x8000U)
                crc = ((crc << 1) ^ 0x1021U) & 0xFFFFU;
            else
                crc = (crc << 1) & 0xFFFFU;
        }
    }
    return crc ^ 0xFFFFU;
}

int crisp_xn297_encode(const unsigned char *addr, int addr_len,
    const unsigned char *payload, int payload_len,
    unsigned char *out, int out_cap)
{
    int i, total;
    unsigned int crc;

    if (!addr || !payload || !out || addr_len < 3 || addr_len > 5 ||
        payload_len < 1 || payload_len > 30)
        return -1;
    total = addr_len + payload_len + 2;
    if (total > (int)sizeof(xn297_scramble) || out_cap < total)
        return -1;

    /* Reverse address order and scramble with PN7 table. */
    for (i = 0; i < addr_len; ++i)
        out[i] = (unsigned char)(addr[addr_len - 1 - i] ^ xn297_scramble[i]);

    /* Bit-reverse each payload byte and scramble. */
    for (i = 0; i < payload_len; ++i)
        out[addr_len + i] = (unsigned char)(bit_reverse8(payload[i]) ^ xn297_scramble[addr_len + i]);

    /* The CRC is scrambled like the bytes before it. */
    crc = xn297_crc16(out, addr_len + payload_len);
    out[addr_len + payload_len] = (unsigned char)(((crc >> 8) & 0xFFU) ^ xn297_scramble[addr_len + payload_len]);
    out[addr_len + payload_len + 1] = (unsigned char)((crc & 0xFFU) ^ xn297_scramble[addr_len + payload_len + 1]);

    return total;
}

int crisp_xn297_decode(const unsigned char *frame, int frame_len, int addr_len,
    unsigned char *addr_out, unsigned char *payload_out, int payload_cap)
{
    int payload_len, i;
    unsigned int expected_crc, got_hi, got_lo, got_crc;

    if (!frame || !payload_out || addr_len < 3 || addr_len > 5 ||
        frame_len < addr_len + 3 || frame_len > (int)sizeof(xn297_scramble))
        return -1;

    payload_len = frame_len - addr_len - 2;
    if (payload_cap < payload_len)
        return -1;

    expected_crc = xn297_crc16(frame, addr_len + payload_len);
    got_hi = (unsigned int)(frame[addr_len + payload_len] ^ xn297_scramble[addr_len + payload_len]);
    got_lo = (unsigned int)(frame[addr_len + payload_len + 1] ^ xn297_scramble[addr_len + payload_len + 1]);
    got_crc = ((got_hi & 0xFFU) << 8) | (got_lo & 0xFFU);
    if (got_crc != expected_crc)
        return -2;

    if (addr_out) {
        for (i = 0; i < addr_len; ++i)
            addr_out[addr_len - 1 - i] = (unsigned char)(frame[i] ^ xn297_scramble[i]);
    }
    for (i = 0; i < payload_len; ++i)
        payload_out[i] = bit_reverse8((unsigned char)(frame[addr_len + i] ^ xn297_scramble[addr_len + i]));

    return payload_len;
}

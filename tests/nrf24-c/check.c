/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include <crisp/nrf24.h>

/* Minimal behavioral mock of two nRF24L01+ radios sharing a virtual air medium. */
struct mock_pkt {
    unsigned char pipe;
    unsigned char len;
    unsigned char no_ack;
    unsigned char bytes[32];
};

struct mock_chip {
    unsigned char regs[32];
    unsigned char addr_p0[5];
    unsigned char addr_p1[5];
    unsigned char addr_p2_5[4];
    unsigned char addr_tx[5];
    unsigned char status_flags;
    int ce;
    int transfers;
    int payload_reads;
    int tx_count;
    struct mock_pkt tx_fifo[3];
    int rx_count;
    struct mock_pkt rx_fifo[3];
    int ack_count;
    struct mock_pkt ack_fifo[3];
    struct mock_chip *peer;
};

static void mock_init(struct mock_chip *c)
{
    memset(c, 0, sizeof(*c));
    c->regs[CRISP_NRF24_REG_CONFIG] = 0x08;
    c->regs[CRISP_NRF24_REG_EN_AA] = 0x3F;
    c->regs[CRISP_NRF24_REG_EN_RXADDR] = 0x03;
    c->regs[CRISP_NRF24_REG_SETUP_AW] = 0x03;
    c->regs[CRISP_NRF24_REG_SETUP_RETR] = 0x03;
    c->regs[CRISP_NRF24_REG_RF_CH] = 0x02;
    c->regs[CRISP_NRF24_REG_RF_SETUP] = 0x0E;
    memset(c->addr_p0, 0xE7, 5);
    memset(c->addr_p1, 0xC2, 5);
    c->addr_p2_5[0] = 0xC3;
    c->addr_p2_5[1] = 0xC4;
    c->addr_p2_5[2] = 0xC5;
    c->addr_p2_5[3] = 0xC6;
    memset(c->addr_tx, 0xE7, 5);
}

static int mock_addr_width(const struct mock_chip *c)
{
    int aw = c->regs[CRISP_NRF24_REG_SETUP_AW] & 0x03;
    return aw == 1 ? 3 : (aw == 2 ? 4 : 5);
}

static unsigned char mock_status(const struct mock_chip *c)
{
    unsigned char pipe = c->rx_count ? (unsigned char)(c->rx_fifo[0].pipe & 0x07) : 0x07;
    unsigned char full = (c->tx_count + c->ack_count >= 3) ? 1 : 0;
    return (unsigned char)(c->status_flags | (pipe << 1) | full);
}

static unsigned char mock_fifo_status(const struct mock_chip *c)
{
    unsigned char f = 0;
    int tx_len = c->tx_count + c->ack_count;
    if (c->rx_count == 0) f |= CRISP_NRF24_FIFO_RX_EMPTY;
    if (c->rx_count >= 3) f |= CRISP_NRF24_FIFO_RX_FULL;
    if (tx_len == 0) f |= CRISP_NRF24_FIFO_TX_EMPTY;
    if (tx_len >= 3) f |= CRISP_NRF24_FIFO_TX_FULL;
    return f;
}

static void mock_pipe_addr(const struct mock_chip *c, int pipe, unsigned char out[5], int w)
{
    if (pipe == 0) {
        memcpy(out, c->addr_p0, (size_t)w);
    } else if (pipe == 1) {
        memcpy(out, c->addr_p1, (size_t)w);
    } else {
        out[0] = c->addr_p2_5[pipe - 2];
        memcpy(out + 1, c->addr_p1 + 1, (size_t)(w - 1));
    }
}

static void mock_transmit(struct mock_chip *tx)
{
    struct mock_pkt pkt;
    struct mock_chip *rx = tx->peer;
    int w, pipe, want_ack, acked = 0;
    unsigned char paddr[5];

    if (tx->tx_count <= 0)
        return;
    pkt = tx->tx_fifo[0];
    if (tx->tx_count > 1)
        memmove(&tx->tx_fifo[0], &tx->tx_fifo[1], (size_t)(tx->tx_count - 1) * sizeof(pkt));
    --tx->tx_count;

    w = mock_addr_width(tx);
    want_ack = !pkt.no_ack && (tx->regs[CRISP_NRF24_REG_EN_AA] & 0x01);
    tx->regs[CRISP_NRF24_REG_OBSERVE_TX] &= 0xF0;

    if (rx && rx->ce &&
        (rx->regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PWR_UP) &&
        (rx->regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PRIM_RX) &&
        rx->regs[CRISP_NRF24_REG_RF_CH] == tx->regs[CRISP_NRF24_REG_RF_CH] &&
        mock_addr_width(rx) == w) {
        rx->regs[CRISP_NRF24_REG_RPD] = 1;
        for (pipe = 0; pipe < 6; ++pipe) {
            if (!(rx->regs[CRISP_NRF24_REG_EN_RXADDR] & (1 << pipe)))
                continue;
            mock_pipe_addr(rx, pipe, paddr, w);
            if (memcmp(paddr, tx->addr_tx, (size_t)w) != 0)
                continue;
            if (rx->rx_count < 3) {
                struct mock_pkt *dst = &rx->rx_fifo[rx->rx_count++];
                dst->pipe = (unsigned char)pipe;
                dst->len = pkt.len;
                dst->no_ack = 0;
                memcpy(dst->bytes, pkt.bytes, pkt.len);
                rx->status_flags |= CRISP_NRF24_STATUS_RX_DR;
            }
            if (want_ack && (rx->regs[CRISP_NRF24_REG_EN_AA] & (1 << pipe))) {
                acked = 1;
                if ((rx->regs[CRISP_NRF24_REG_FEATURE] & CRISP_NRF24_FEATURE_EN_ACK_PAY) &&
                    (tx->regs[CRISP_NRF24_REG_FEATURE] & CRISP_NRF24_FEATURE_EN_ACK_PAY)) {
                    int k;
                    for (k = 0; k < rx->ack_count; ++k) {
                        if (rx->ack_fifo[k].pipe == (unsigned char)pipe) {
                            if (tx->rx_count < 3) {
                                struct mock_pkt *tdst = &tx->rx_fifo[tx->rx_count++];
                                *tdst = rx->ack_fifo[k];
                                tdst->pipe = 0;
                                tx->status_flags |= CRISP_NRF24_STATUS_RX_DR;
                            }
                            rx->status_flags |= CRISP_NRF24_STATUS_TX_DS;
                            if (k + 1 < rx->ack_count) {
                                memmove(&rx->ack_fifo[k], &rx->ack_fifo[k + 1],
                                    (size_t)(rx->ack_count - k - 1) * sizeof(pkt));
                            }
                            --rx->ack_count;
                            break;
                        }
                    }
                }
            }
            break;
        }
    }

    if (!want_ack || acked) {
        tx->status_flags |= CRISP_NRF24_STATUS_TX_DS;
    } else {
        int arc = tx->regs[CRISP_NRF24_REG_SETUP_RETR] & 0x0F;
        int plos = ((tx->regs[CRISP_NRF24_REG_OBSERVE_TX] >> 4) & 0x0F) + 1;
        if (plos > 15) plos = 15;
        tx->regs[CRISP_NRF24_REG_OBSERVE_TX] = (unsigned char)((plos << 4) | arc);
        tx->status_flags |= CRISP_NRF24_STATUS_MAX_RT;
    }
}

static int mock_set_ce(void *ctx, int high)
{
    struct mock_chip *c = ctx;
    int rising = high && !c->ce;
    c->ce = high ? 1 : 0;
    if (rising &&
        (c->regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PWR_UP) &&
        !(c->regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PRIM_RX) &&
        c->tx_count > 0) {
        mock_transmit(c);
    }
    if (!c->ce || !(c->regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PWR_UP) ||
        !(c->regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PRIM_RX)) {
        c->regs[CRISP_NRF24_REG_RPD] = 0;
    }
    return 0;
}

static int mock_spi_transfer(void *ctx, const unsigned char *tx, unsigned char *rx, int count)
{
    struct mock_chip *c = ctx;
    unsigned char cmd;
    int i, reg;

    assert(count >= 1);
    ++c->transfers;
    cmd = tx[0];
    if (rx) {
        memset(rx, 0, (size_t)count);
        rx[0] = mock_status(c);
    }

    if ((cmd & 0xE0) == 0x00) {
        reg = cmd & 0x1F;
        if (rx && count >= 2) {
            if (reg == CRISP_NRF24_REG_STATUS) rx[1] = mock_status(c);
            else if (reg == CRISP_NRF24_REG_FIFO_STATUS) rx[1] = mock_fifo_status(c);
            else if (reg == CRISP_NRF24_REG_RX_ADDR_P0) memcpy(rx + 1, c->addr_p0, (size_t)(count - 1));
            else if (reg == CRISP_NRF24_REG_RX_ADDR_P1) memcpy(rx + 1, c->addr_p1, (size_t)(count - 1));
            else if (reg >= CRISP_NRF24_REG_RX_ADDR_P2 && reg <= CRISP_NRF24_REG_RX_ADDR_P5)
                rx[1] = c->addr_p2_5[reg - CRISP_NRF24_REG_RX_ADDR_P2];
            else if (reg == CRISP_NRF24_REG_TX_ADDR) memcpy(rx + 1, c->addr_tx, (size_t)(count - 1));
            else rx[1] = c->regs[reg];
        }
    } else if ((cmd & 0xE0) == 0x20) {
        reg = cmd & 0x1F;
        if (count >= 2) {
            if (reg == CRISP_NRF24_REG_STATUS) {
                c->status_flags = (unsigned char)(c->status_flags & ~(tx[1] & 0x70));
            } else if (reg == CRISP_NRF24_REG_RX_ADDR_P0) {
                memcpy(c->addr_p0, tx + 1, (size_t)((count - 1) > 5 ? 5 : (count - 1)));
            } else if (reg == CRISP_NRF24_REG_RX_ADDR_P1) {
                memcpy(c->addr_p1, tx + 1, (size_t)((count - 1) > 5 ? 5 : (count - 1)));
            } else if (reg >= CRISP_NRF24_REG_RX_ADDR_P2 && reg <= CRISP_NRF24_REG_RX_ADDR_P5) {
                c->addr_p2_5[reg - CRISP_NRF24_REG_RX_ADDR_P2] = tx[1];
            } else if (reg == CRISP_NRF24_REG_TX_ADDR) {
                memcpy(c->addr_tx, tx + 1, (size_t)((count - 1) > 5 ? 5 : (count - 1)));
            } else if (reg == CRISP_NRF24_REG_RF_CH) {
                c->regs[reg] = (unsigned char)(tx[1] & 0x7F);
                c->regs[CRISP_NRF24_REG_OBSERVE_TX] &= 0x0F;
            } else if (reg != CRISP_NRF24_REG_OBSERVE_TX && reg != CRISP_NRF24_REG_RPD) {
                c->regs[reg] = tx[1];
            }
        }
    } else if (cmd == CRISP_NRF24_CMD_R_RX_PL_WID) {
        if (rx && count >= 2)
            rx[1] = c->rx_count ? c->rx_fifo[0].len : 0;
    } else if (cmd == CRISP_NRF24_CMD_R_RX_PAYLOAD) {
        ++c->payload_reads;
        if (c->rx_count > 0) {
            if (rx) {
                int n = count - 1;
                if (n > c->rx_fifo[0].len) n = c->rx_fifo[0].len;
                for (i = 0; i < n; ++i)
                    rx[1 + i] = c->rx_fifo[0].bytes[i];
            }
            if (c->rx_count > 1)
                memmove(&c->rx_fifo[0], &c->rx_fifo[1], (size_t)(c->rx_count - 1) * sizeof(struct mock_pkt));
            --c->rx_count;
        }
    } else if (cmd == CRISP_NRF24_CMD_W_TX_PAYLOAD || cmd == CRISP_NRF24_CMD_W_TX_PAYLOAD_NOACK) {
        if (c->tx_count + c->ack_count < 3 && count >= 2) {
            struct mock_pkt *dst = &c->tx_fifo[c->tx_count++];
            dst->pipe = 0;
            dst->len = (unsigned char)((count - 1) > 32 ? 32 : (count - 1));
            dst->no_ack = (unsigned char)(cmd == CRISP_NRF24_CMD_W_TX_PAYLOAD_NOACK &&
                (c->regs[CRISP_NRF24_REG_FEATURE] & CRISP_NRF24_FEATURE_EN_DYN_ACK));
            memcpy(dst->bytes, tx + 1, dst->len);
        }
    } else if ((cmd & 0xF8) == CRISP_NRF24_CMD_W_ACK_PAYLOAD) {
        if (c->tx_count + c->ack_count < 3 && count >= 2) {
            struct mock_pkt *dst = &c->ack_fifo[c->ack_count++];
            dst->pipe = (unsigned char)(cmd & 0x07);
            dst->len = (unsigned char)((count - 1) > 32 ? 32 : (count - 1));
            dst->no_ack = 0;
            memcpy(dst->bytes, tx + 1, dst->len);
        }
    } else if (cmd == CRISP_NRF24_CMD_FLUSH_TX) {
        c->tx_count = 0;
        c->ack_count = 0;
    } else if (cmd == CRISP_NRF24_CMD_FLUSH_RX) {
        c->rx_count = 0;
    }
    return 0;
}

static void bind_radio(struct crisp_nrf24_radio *r, struct mock_chip *c)
{
    memset(r, 0, sizeof(*r));
    r->spi.context = c;
    r->spi.transfer = mock_spi_transfer;
    r->ce_context = c;
    r->set_ce = mock_set_ce;
}

static void test_fixed_and_multipipe(void)
{
    struct mock_chip chip_tx, chip_rx;
    struct crisp_nrf24_radio tx, rx;
    static const unsigned char p1[5] = {0x11, 0x22, 0x33, 0x44, 0x55};
    static const unsigned char p2[5] = {0xAA, 0x22, 0x33, 0x44, 0x55};
    unsigned char buf[16];
    int pipe = -1, n, transfers;

    mock_init(&chip_tx);
    mock_init(&chip_rx);
    chip_tx.peer = &chip_rx;
    chip_rx.peer = &chip_tx;
    bind_radio(&tx, &chip_tx);
    bind_radio(&rx, &chip_rx);

    assert(crisp_nrf24_init(&tx, 76, 5) == 0);
    assert(crisp_nrf24_init(&rx, 76, 5) == 0);

    assert(crisp_nrf24_open_rx_pipe(&rx, 1, p1) == 0);
    assert(crisp_nrf24_open_rx_pipe(&rx, 2, p2) == 0);
    assert(crisp_nrf24_start_listening(&rx) == 0);
    memset(buf, 0xA5, sizeof(buf));
    assert(crisp_nrf24_read(&rx, buf, (int)sizeof(buf)) == 0);
    assert(chip_rx.payload_reads == 0);
    for (n = 0; n < (int)sizeof(buf); ++n)
        assert(buf[n] == 0xA5);

    assert(crisp_nrf24_open_tx_pipe(&tx, p1) == 0);
    transfers = chip_tx.transfers;
    assert(crisp_nrf24_send(&tx, (const unsigned char *)"LONGER", 6) == -1);
    assert(crisp_nrf24_send_no_ack(&tx, (const unsigned char *)"LONGER", 6) == -1);
    assert(chip_tx.transfers == transfers && chip_tx.ce == 0);
    assert(!tx.dyn_ack && chip_rx.rx_count == 0);
    assert(crisp_nrf24_send(&tx, (const unsigned char *)"HELLO", 5) == 0);
    assert(crisp_nrf24_carrier_detect(&rx) == 1);
    assert(crisp_nrf24_available(&rx, &pipe) == 1 && pipe == 1);
    n = crisp_nrf24_read(&rx, buf, (int)sizeof(buf));
    assert(n == 5 && memcmp(buf, "HELLO", 5) == 0);
    assert(crisp_nrf24_available(&rx, 0) == 0);

    assert(crisp_nrf24_send(&tx, (const unsigned char *)"AB", 2) == 0);
    n = crisp_nrf24_read(&rx, buf, (int)sizeof(buf));
    assert(n == 5 && memcmp(buf, "AB\0\0\0", 5) == 0);

    assert(crisp_nrf24_send(&tx, (const unsigned char *)"ABCDE", 5) == 0);
    memset(buf, 0xA5, sizeof(buf));
    assert(crisp_nrf24_read(&rx, buf, 2) == 2);
    assert(memcmp(buf, "AB", 2) == 0 && buf[2] == 0xA5);
    assert(crisp_nrf24_available(&rx, 0) == 0);

    /* Pipe 2 shares P1 MSBytes and supplies LSByte 0xAA. */
    assert(crisp_nrf24_open_tx_pipe(&tx, p2) == 0);
    assert(crisp_nrf24_send(&tx, (const unsigned char *)"WORLD", 5) == 0);
    assert(crisp_nrf24_available(&rx, &pipe) == 1 && pipe == 2);
    n = crisp_nrf24_read(&rx, buf, (int)sizeof(buf));
    assert(n == 5 && memcmp(buf, "WORLD", 5) == 0);

    /* Power down / power up and channel retune isolation. */
    assert(crisp_nrf24_set_channel(&tx, 42) == 0);
    assert(crisp_nrf24_send(&tx, (const unsigned char *)"MISS!", 5) == -2);
    assert(crisp_nrf24_power_down(&rx) == 0);
    assert((chip_rx.regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PWR_UP) == 0);
    assert(crisp_nrf24_power_up(&rx) == 0);
    assert((chip_rx.regs[CRISP_NRF24_REG_CONFIG] & CRISP_NRF24_CONFIG_PWR_UP) != 0);
}

static void test_dynamic_noack_ackpayload_and_observe(void)
{
    struct mock_chip chip_tx, chip_rx;
    struct crisp_nrf24_radio tx, rx;
    static const unsigned char addr[4] = {0xA1, 0xB2, 0xC3, 0xD4};
    unsigned char buf[32], payload[32];
    int plos = -1, arc = -1, n, i, pipe = -1;

    mock_init(&chip_tx);
    mock_init(&chip_rx);
    chip_tx.peer = &chip_rx;
    chip_rx.peer = &chip_tx;
    bind_radio(&tx, &chip_tx);
    bind_radio(&rx, &chip_rx);

    assert(crisp_nrf24_init(&tx, 90, 8) == 0);
    assert(crisp_nrf24_init(&rx, 90, 8) == 0);
    assert(crisp_nrf24_set_address_width(&tx, 4) == 0);
    assert(crisp_nrf24_set_address_width(&rx, 4) == 0);
    assert(crisp_nrf24_enable_dynamic_payloads(&tx, 1) == 0);
    assert(crisp_nrf24_enable_dynamic_payloads(&rx, 1) == 0);
    assert(crisp_nrf24_enable_ack_payload(&tx, 1) == 0);
    assert(crisp_nrf24_enable_ack_payload(&rx, 1) == 0);

    assert(crisp_nrf24_open_rx_pipe(&rx, 1, addr) == 0);
    assert(crisp_nrf24_write_ack_payload(&rx, 1, (const unsigned char *)"PONG!", 5) == 0);
    assert(crisp_nrf24_start_listening(&rx) == 0);

    assert(crisp_nrf24_open_tx_pipe(&tx, addr) == 0);
    assert(crisp_nrf24_send(&tx, (const unsigned char *)"HI", 2) == 0);

    /* Receiver got 2-byte dynamic payload. */
    assert(crisp_nrf24_read_payload_width(&rx) == 2);
    n = crisp_nrf24_read(&rx, buf, (int)sizeof(buf));
    assert(n == 2 && memcmp(buf, "HI", 2) == 0);

    /* Transmitter received piggybacked 5-byte ACK payload on pipe 0. */
    assert(crisp_nrf24_available(&tx, &pipe) == 1 && pipe == 0);
    n = crisp_nrf24_read(&tx, buf, (int)sizeof(buf));
    assert(n == 5 && memcmp(buf, "PONG!", 5) == 0);

    memset(buf, 0xA5, sizeof(buf));
    assert(crisp_nrf24_read(&rx, buf, (int)sizeof(buf)) == 0);
    assert(chip_rx.payload_reads == 1 && buf[0] == 0xA5);

    for (i = 0; i < (int)sizeof(payload); ++i)
        payload[i] = (unsigned char)(i * 3);
    assert(crisp_nrf24_send_no_ack(&tx, payload, (int)sizeof(payload)) == 0);
    n = crisp_nrf24_read(&rx, buf, (int)sizeof(buf));
    assert(n == 32 && memcmp(buf, payload, sizeof(buf)) == 0);

    /* Stop RX listening: NOACK still succeeds, normal send hits MAX_RT and updates OBSERVE_TX. */
    assert(crisp_nrf24_stop_listening(&rx) == 0);
    assert(crisp_nrf24_send_no_ack(&tx, (const unsigned char *)"BCAST", 5) == 0);
    assert(crisp_nrf24_set_retries(&tx, 2, 7) == 0);
    assert(crisp_nrf24_send(&tx, (const unsigned char *)"LOST", 4) == -2);
    assert(crisp_nrf24_observe_tx(&tx, &plos, &arc) == 0);
    assert(plos == 1 && arc == 7);
}

static void test_xn297_framing(void)
{
    static const unsigned char addr[5] = {0xCC, 0xCC, 0xCC, 0xCC, 0xCC};
    static const unsigned char payload[8] = {0x10, 0x20, 0x30, 0x40, 0x55, 0xAA, 0x01, 0xFE};
    unsigned char frame[32];
    unsigned char got_addr[5];
    unsigned char got_payload[16];
    int flen, plen;

    flen = crisp_xn297_encode(addr, 5, payload, 8, frame, (int)sizeof(frame));
    assert(flen == 5 + 8 + 2);

    plen = crisp_xn297_decode(frame, flen, 5, got_addr, got_payload, (int)sizeof(got_payload));
    assert(plen == 8);
    assert(memcmp(got_addr, addr, 5) == 0);
    assert(memcmp(got_payload, payload, 8) == 0);

    /* On the air the CRC is that of the published XN297 drivers: CRC-16 from
     * 0xB5D2 over the scrambled bytes, XORed with a constant for the length. */
    {
        static const struct { int len; unsigned int xorout; } published[] = {
            {1, 0x8BBBU}, {2, 0x85E1U}, {3, 0x3E8CU}, {4, 0x451EU},
            {5, 0x18E6U}, {6, 0x6B24U}, {7, 0xE7ABU}, {8, 0x3828U}
        };
        int n, i, bit;
        for (n = 0; n < (int)(sizeof(published) / sizeof(published[0])); ++n) {
            unsigned int crc = 0xB5D2U;
            int size = 5 + published[n].len;
            assert(crisp_xn297_encode(addr, 5, payload, published[n].len, frame,
                (int)sizeof(frame)) == size + 2);
            for (i = 0; i < size; ++i) {
                crc ^= (unsigned int)frame[i] << 8;
                for (bit = 0; bit < 8; ++bit)
                    crc = ((crc << 1) ^ (crc & 0x8000U ? 0x1021U : 0U)) & 0xFFFFU;
            }
            crc ^= published[n].xorout;
            assert(frame[size] == (crc >> 8));
            assert(frame[size + 1] == (crc & 0xFFU));
        }
    }

    /* Flipping any bit must fail CRC check with -2. */
    frame[6] ^= 0x04;
    assert(crisp_xn297_decode(frame, flen, 5, got_addr, got_payload, (int)sizeof(got_payload)) == -2);

    /* Boundary / invalid argument checks. */
    assert(crisp_xn297_encode(0, 5, payload, 8, frame, (int)sizeof(frame)) == -1);
    assert(crisp_xn297_encode(addr, 2, payload, 8, frame, (int)sizeof(frame)) == -1);
    assert(crisp_xn297_encode(addr, 5, payload, 8, frame, 10) == -1);
    assert(crisp_xn297_decode(frame, flen, 5, got_addr, got_payload, 4) == -1);
}

static void test_invalid_args(void)
{
    struct crisp_nrf24_radio r;
    struct mock_chip c;
    unsigned char b[4] = {1, 2, 3, 4};

    mock_init(&c);
    bind_radio(&r, &c);
    assert(crisp_nrf24_init(0, 76, 5) == -1);
    assert(crisp_nrf24_init(&r, 126, 5) == -1);
    assert(crisp_nrf24_init(&r, 76, 0) == -1);
    assert(crisp_nrf24_init(&r, 76, 33) == -1);
    assert(crisp_nrf24_init(&r, 76, 5) == 0);
    assert(crisp_nrf24_set_channel(&r, -1) == -1);
    assert(crisp_nrf24_set_address_width(&r, 2) == -1);
    assert(crisp_nrf24_set_address_width(&r, 6) == -1);
    assert(crisp_nrf24_open_rx_pipe(&r, 6, b) == -1);
    assert(crisp_nrf24_send(&r, b, 0) == -1);
    assert(crisp_nrf24_send(&r, b, 33) == -1);
}

int main(void)
{
    test_fixed_and_multipipe();
    test_dynamic_noack_ackpayload_and_observe();
    test_xn297_framing();
    test_invalid_args();
    return 0;
}

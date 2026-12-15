/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include "crisp/nrf24.h"

struct fake {
    unsigned char reg[32];
    unsigned char flags;
    unsigned char address[5];
    unsigned char rx[32];
    unsigned char tx[32];
    int ce;
    int rx_size;
    int tx_size;
    int silence;
    int disconnected;
    unsigned long elapsed;
    unsigned long tx_done;
    unsigned char tx_result;
};

static int spi(void *context, const unsigned char *tx, unsigned char *rx, int n)
{
    struct fake *f = context;
    unsigned char op = tx[0], reg = op & 31;
    if (f->tx_done && f->elapsed >= f->tx_done) {
        f->flags |= f->tx_result;
        f->tx_done = 0;
    }
    if (rx) rx[0] = f->flags;
    if (op == 0xe1) f->tx_size = 0;
    else if (op == 0xe2) f->rx_size = 0;
    else if (op == 0xa0) { memcpy(f->tx, tx + 1, (size_t)n - 1); f->tx_size = n - 1; }
    else if (op == 0x61) {
        assert(f->rx_size == n - 1 && rx);
        memcpy(rx + 1, f->rx, (size_t)n - 1);
        f->rx_size = 0;
    } else if (op == 0xff) {
        assert(n == 1);
    } else if ((op & 0xe0) == 0x20) {
        if (reg == 7) f->flags &= (unsigned char)~tx[1];
        else if (reg == 0x10) memcpy(f->address, tx + 1, 5);
        else if (reg == 0x0a) assert(n == 6);
        else f->reg[reg] = tx[1];
    } else if (reg == 0x17 && rx) {
        rx[1] = f->rx_size ? 0 : 1;
    } else if ((op & 0xe0) == 0 && rx && n == 2) {
        rx[1] = f->disconnected ? 0xff : f->reg[reg];
    } else {
        assert(0);
    }
    return 0;
}

static int ce(void *context, int level)
{
    struct fake *f = context;
    f->ce = level;
    if (level && !(f->reg[0] & 1) && f->tx_size && !f->silence)
        f->flags |= 0x20;
    return 0;
}

static void delay(void *context, unsigned int us)
{
    struct fake *f = context;
    f->elapsed += us;
}

int main(void)
{
    struct fake f;
    struct crisp_nrf24 radio = {{0, spi}, ce, delay, 0, 0};
    const unsigned char addr[] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
    unsigned char value = 14;
    memset(&f, 0, sizeof f);
    radio.spi.context = &f;
    assert(crisp_nrf24_init(&radio, 126, addr, 1) == -1);
    f.disconnected = 1;
    assert(crisp_nrf24_init(&radio, 76, addr, 1) == -2);
    f.disconnected = 0;
    assert(crisp_nrf24_init(&radio, 76, addr, 1) == 0);
    assert(f.elapsed >= 100000UL && f.reg[5] == 76 && f.reg[1] == 0);
    assert(memcmp(addr, f.address, 5) == 0);
    assert(crisp_nrf24_send(&radio, &value, 1) == 0);
    assert(f.ce == 0 && f.tx[0] == 14 && !(f.flags & 0x20));
    f.silence = 1;
    assert(crisp_nrf24_send(&radio, &value, 1) == -3 && f.tx_size == 0);
    assert(crisp_nrf24_set_auto_ack(&radio, 1, 16, 4000) == -1);
    assert(crisp_nrf24_set_auto_ack(&radio, 1, 5, 751) == -1);
    assert(f.reg[1] == 0 && f.reg[4] == 0);
    assert(crisp_nrf24_set_auto_ack(&radio, 1, 15, 4000) == 0);
    assert(f.reg[1] == 1 && f.reg[4] == 0xff);
    f.tx_done = f.elapsed + 62000UL;
    f.tx_result = 0x10;
    assert(crisp_nrf24_send(&radio, &value, 1) == -4 && f.tx_size == 0);
    f.tx_done = f.elapsed + 59000UL;
    f.tx_result = 0x20;
    assert(crisp_nrf24_send(&radio, &value, 1) == 0);
    assert(crisp_nrf24_listen(&radio, 1) == 0 && f.ce && (f.reg[0] & 1));
    assert(crisp_nrf24_set_auto_ack(&radio, 0, 0, 250) == -1);
    assert(crisp_nrf24_receive(&radio, &value, 1) == 0);
    f.rx[0] = 7; f.rx_size = 1; f.flags |= 0x40;
    assert(crisp_nrf24_receive(&radio, &value, 1) == 1 && value == 7 && !(f.flags & 0x40));
    assert(crisp_nrf24_receive(&radio, &value, 1) == 0);
    assert(crisp_nrf24_listen(&radio, 0) == 0 && !f.ce);
    assert(crisp_nrf24_set_auto_ack(&radio, 0, 0, 250) == 0);
    assert(f.reg[1] == 0 && f.reg[4] == 0);
    return 0;
}

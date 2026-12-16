/* SPDX-License-Identifier: MIT */
#include <assert.h>
#include <string.h>
#include "crisp/nrf24.h"

struct fake {
    unsigned char reg[32];
    unsigned char flags;
    unsigned char address[5], rx0[5], rx1[5];
    unsigned char ack_pipe, rx_pipe, fifo_flags;
    unsigned char rx[32];
    unsigned char tx[32];
    int ce;
    int rx_size;
    int width_override;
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
    if (rx) rx[0] = (unsigned char)(f->flags | ((f->rx_size ? f->rx_pipe : 7) << 1));
    if (op == 0xe1) f->tx_size = 0;
    else if (op == 0xe2) f->rx_size = 0;
    else if (op == 0xa0 || op == 0xb0 || (op & 0xf8) == 0xa8) {
        memcpy(f->tx, tx + 1, (size_t)n - 1);
        f->tx_size = n - 1;
        f->ack_pipe = op & 7;
    }
    else if (op == 0x60) {
        assert(n == 2 && rx);
        rx[1] = (unsigned char)(f->width_override < 0 ? f->rx_size : f->width_override);
    }
    else if (op == 0x61) {
        assert(f->rx_size == n - 1 && rx);
        memcpy(rx + 1, f->rx, (size_t)n - 1);
        f->rx_size = 0;
    } else if (op == 0xff) {
        assert(n == 1);
    } else if ((op & 0xe0) == 0x20) {
        if (reg == 7) f->flags &= (unsigned char)~tx[1];
        else if (reg == 0x10) memcpy(f->address, tx + 1, (size_t)n - 1);
        else if (reg == 0x0a) memcpy(f->rx0, tx + 1, (size_t)n - 1);
        else if (reg == 0x0b) memcpy(f->rx1, tx + 1, (size_t)n - 1);
        else f->reg[reg] = tx[1];
    } else if (reg == 0x17 && rx) {
        rx[1] = (unsigned char)((f->rx_size ? 0 : 1) | f->fifo_flags);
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
    struct crisp_nrf24 radio = {{0, spi}, ce, delay, 0, 0, 0, 0, 0, {0}, {0}};
    const unsigned char addr[] = {0xa1, 0xb2, 0xc3, 0xd4, 0xe5};
    const unsigned char destination[] = {66, 2, 3, 4};
    const unsigned char parent[] = {19, 2, 3, 4};
    int pipe = -1;
    unsigned char value = 14;
    unsigned char packet[33];
    memset(&f, 0, sizeof f);
    f.width_override = -1;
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
    assert(crisp_nrf24_set_dynamic_payloads(&radio, 1) == -1);
    assert(crisp_nrf24_set_auto_ack(&radio, 1, 3, 750) == 0);
    assert(crisp_nrf24_set_dynamic_payloads(&radio, 1) == 0);
    assert(f.reg[0x1d] == 4 && f.reg[0x1c] == 1);
    assert(crisp_nrf24_set_auto_ack(&radio, 0, 0, 250) == -1);
    f.silence = 0;
    memset(packet, 42, sizeof packet);
    assert(crisp_nrf24_send(&radio, packet, 0) == -1);
    assert(crisp_nrf24_send(&radio, packet, 33) == -1);
    assert(crisp_nrf24_send(&radio, packet, 32) == 0 && f.tx_size == 32);
    assert(crisp_nrf24_listen(&radio, 1) == 0);
    assert(crisp_nrf24_set_dynamic_payloads(&radio, 0) == -1);
    assert(crisp_nrf24_receive_dynamic(&radio, packet, 32) == 0);
    f.rx_size = 32;
    memset(f.rx, 73, sizeof f.rx);
    assert(crisp_nrf24_receive(&radio, packet, 1) == -1);
    assert(crisp_nrf24_receive_dynamic(&radio, packet, 31) == -5);
    assert(f.rx_size == 32 && packet[0] == 42);
    assert(crisp_nrf24_receive_dynamic(&radio, packet, 33) == 32);
    assert(packet[0] == 73 && packet[31] == 73 && packet[32] == 42);
    f.rx_size = 1; f.width_override = 33; f.flags |= 0x40;
    assert(crisp_nrf24_receive_dynamic(&radio, packet, 32) == -6);
    assert(f.rx_size == 0 && !(f.flags & 0x40) && packet[0] == 73);
    f.rx_size = 1; f.width_override = 0;
    assert(crisp_nrf24_receive_dynamic(&radio, packet, 32) == -6 && f.rx_size == 0);
    f.rx_size = 1; f.width_override = -1; f.rx[0] = 9;
    assert(crisp_nrf24_receive_dynamic(&radio, packet, 1) == 1 && packet[0] == 9);
    assert(crisp_nrf24_listen(&radio, 0) == 0);
    assert(crisp_nrf24_set_dynamic_payloads(&radio, 0) == 0);
    assert(f.reg[0x1d] == 0 && f.reg[0x1c] == 0);
    assert(crisp_nrf24_send(&radio, packet, 32) == -1);
    assert(crisp_nrf24_address_width(&radio, 4) == 0 && f.reg[3] == 2);
    assert(crisp_nrf24_set_rf(&radio, 2000, 1, 16) == 0 && f.reg[6] == 10);
    assert(crisp_nrf24_open_tx(&radio, destination) == 0);
    assert(crisp_nrf24_open_rx(&radio, 0, parent) == 0);
    assert(crisp_nrf24_open_rx(&radio, 1, parent) == 0 && f.rx1[0] == 19);
    assert(crisp_nrf24_open_rx(&radio, 2, destination) == 0 && f.reg[0x0c] == 66);
    assert(crisp_nrf24_network_ack(&radio, 1, 4, 1, 1) == -1);
    assert(crisp_nrf24_network_ack(&radio, 7, 5, 1, 1) == 0 && f.reg[0x1d] == 7);
    assert(crisp_nrf24_listen(&radio, 1) == 0 && f.reg[2] == 7 && f.rx0[0] == 19);
    assert(crisp_nrf24_write_ack(&radio, 2, destination, 4) == 0 && f.ack_pipe == 2);
    f.fifo_flags = 0x20;
    assert(crisp_nrf24_write_ack(&radio, 2, destination, 4) == -7);
    f.rx_size = 1; f.rx_pipe = 1; f.rx[0] = 15;
    assert(crisp_nrf24_receive_from(&radio, packet, 32, &pipe) == 1 && pipe == 1 && packet[0] == 15);
    f.rx_size = 2; f.rx_pipe = 2; f.rx[0] = 16; f.rx[1] = 17;
    assert(crisp_nrf24_receive_from(&radio, packet, 1, &pipe) == -5 && pipe == 1 && packet[0] == 15);
    assert(crisp_nrf24_receive_from(&radio, packet, 2, &pipe) == 2 && pipe == 2 && packet[1] == 17);
    assert(crisp_nrf24_listen(&radio, 0) == 0 && f.rx0[0] == 66 && f.tx_size == 0);
    assert(crisp_nrf24_send_no_ack(&radio, destination, 1) == 0);
    f.flags |= 0x40;
    assert(crisp_nrf24_abort_tx(&radio) == 0 && !f.ce && f.tx_size == 0);
    assert(f.flags == 0x40);
    f.fifo_flags = 0x10;
    assert(crisp_nrf24_start_tx(&radio) == 0 && !f.ce);
    assert(crisp_nrf24_tx_status(&radio) == 1);
    f.fifo_flags = 0x20;
    assert(crisp_nrf24_queue(&radio, destination, 1, 0) == -7);
    f.fifo_flags = 0;
    assert(crisp_nrf24_queue(&radio, destination, 1, 1) == 0 && f.tx_size == 1 && !f.ce);
    assert(crisp_nrf24_start_tx(&radio) == 0 && f.ce);
    assert(crisp_nrf24_tx_status(&radio) == 0 && f.ce);
    f.flags |= 0x10;
    assert(crisp_nrf24_tx_status(&radio) == -4 && !f.ce && f.tx_size == 1);
    assert(crisp_nrf24_start_tx(&radio) == 0 && f.ce && !(f.flags & 0x10));
    assert(crisp_nrf24_abort_tx(&radio) == 0 && !f.ce && !f.tx_size);
    return 0;
}

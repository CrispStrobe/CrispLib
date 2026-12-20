/* SPDX-License-Identifier: MIT */
#ifndef CRISP_NRF24_H
#define CRISP_NRF24_H

#include <crisp/spi_peripherals.h>

/* nRF24L01+ register addresses */
#define CRISP_NRF24_REG_CONFIG      0x00
#define CRISP_NRF24_REG_EN_AA       0x01
#define CRISP_NRF24_REG_EN_RXADDR   0x02
#define CRISP_NRF24_REG_SETUP_AW    0x03
#define CRISP_NRF24_REG_SETUP_RETR  0x04
#define CRISP_NRF24_REG_RF_CH       0x05
#define CRISP_NRF24_REG_RF_SETUP    0x06
#define CRISP_NRF24_REG_STATUS      0x07
#define CRISP_NRF24_REG_OBSERVE_TX  0x08
#define CRISP_NRF24_REG_RPD         0x09
#define CRISP_NRF24_REG_RX_ADDR_P0  0x0A
#define CRISP_NRF24_REG_RX_ADDR_P1  0x0B
#define CRISP_NRF24_REG_RX_ADDR_P2  0x0C
#define CRISP_NRF24_REG_RX_ADDR_P3  0x0D
#define CRISP_NRF24_REG_RX_ADDR_P4  0x0E
#define CRISP_NRF24_REG_RX_ADDR_P5  0x0F
#define CRISP_NRF24_REG_TX_ADDR     0x10
#define CRISP_NRF24_REG_RX_PW_P0    0x11
#define CRISP_NRF24_REG_FIFO_STATUS 0x17
#define CRISP_NRF24_REG_DYNPD       0x1C
#define CRISP_NRF24_REG_FEATURE     0x1D

/* nRF24L01+ SPI commands */
#define CRISP_NRF24_CMD_R_REGISTER         0x00
#define CRISP_NRF24_CMD_W_REGISTER         0x20
#define CRISP_NRF24_CMD_R_RX_PL_WID        0x60
#define CRISP_NRF24_CMD_R_RX_PAYLOAD       0x61
#define CRISP_NRF24_CMD_W_TX_PAYLOAD       0xA0
#define CRISP_NRF24_CMD_W_ACK_PAYLOAD      0xA8
#define CRISP_NRF24_CMD_W_TX_PAYLOAD_NOACK 0xB0
#define CRISP_NRF24_CMD_FLUSH_TX           0xE1
#define CRISP_NRF24_CMD_FLUSH_RX           0xE2
#define CRISP_NRF24_CMD_NOP                0xFF

/* Bit definitions */
#define CRISP_NRF24_CONFIG_PRIM_RX 0x01
#define CRISP_NRF24_CONFIG_PWR_UP  0x02
#define CRISP_NRF24_CONFIG_CRCO    0x04
#define CRISP_NRF24_CONFIG_EN_CRC  0x08

#define CRISP_NRF24_STATUS_TX_FULL 0x01
#define CRISP_NRF24_STATUS_MAX_RT  0x10
#define CRISP_NRF24_STATUS_TX_DS   0x20
#define CRISP_NRF24_STATUS_RX_DR   0x40

#define CRISP_NRF24_FIFO_RX_EMPTY  0x01
#define CRISP_NRF24_FIFO_RX_FULL   0x02
#define CRISP_NRF24_FIFO_TX_EMPTY  0x10
#define CRISP_NRF24_FIFO_TX_FULL   0x20

#define CRISP_NRF24_FEATURE_EN_DYN_ACK 0x01
#define CRISP_NRF24_FEATURE_EN_ACK_PAY 0x02
#define CRISP_NRF24_FEATURE_EN_DPL     0x04

#define CRISP_NRF24_MAX_PAYLOAD 32
#define CRISP_NRF24_MAX_CHANNEL 125

/* Caller-owned radio handle. Populate spi, ce_context, set_ce (and optional
 * delay_us) before calling crisp_nrf24_init(). */
struct crisp_nrf24_radio {
    struct crisp_spi_bus spi;
    void *ce_context;
    int (*set_ce)(void *, int);
    void (*delay_us)(void *, int);
    unsigned char config;
    unsigned char channel;
    unsigned char addr_width;
    unsigned char payload_size;
    unsigned char dyn_payload;
    unsigned char ack_payload;
    unsigned char dyn_ack;
};

/* Lifecycle and low-level register access */
int crisp_nrf24_init(struct crisp_nrf24_radio *radio, int channel, int payload_size);
int crisp_nrf24_read_reg(const struct crisp_nrf24_radio *radio, int reg, unsigned char *value);
int crisp_nrf24_write_reg(const struct crisp_nrf24_radio *radio, int reg, int value);
int crisp_nrf24_status(const struct crisp_nrf24_radio *radio);
int crisp_nrf24_flush_tx(const struct crisp_nrf24_radio *radio);
int crisp_nrf24_flush_rx(const struct crisp_nrf24_radio *radio);

/* Radio configuration */
int crisp_nrf24_set_channel(struct crisp_nrf24_radio *radio, int channel);
int crisp_nrf24_set_address_width(struct crisp_nrf24_radio *radio, int width);
int crisp_nrf24_set_retries(const struct crisp_nrf24_radio *radio, int delay, int count);
int crisp_nrf24_set_auto_ack(const struct crisp_nrf24_radio *radio, int pipe_mask);
int crisp_nrf24_enable_dynamic_payloads(struct crisp_nrf24_radio *radio, int enable);
int crisp_nrf24_enable_ack_payload(struct crisp_nrf24_radio *radio, int enable);
int crisp_nrf24_enable_dynamic_ack(struct crisp_nrf24_radio *radio, int enable);
int crisp_nrf24_power_down(struct crisp_nrf24_radio *radio);
int crisp_nrf24_power_up(struct crisp_nrf24_radio *radio);

/* Pipe addressing and TX/RX mode switching */
int crisp_nrf24_open_tx_pipe(struct crisp_nrf24_radio *radio, const unsigned char *addr);
int crisp_nrf24_open_rx_pipe(struct crisp_nrf24_radio *radio, int pipe, const unsigned char *addr);
int crisp_nrf24_start_listening(struct crisp_nrf24_radio *radio);
int crisp_nrf24_stop_listening(struct crisp_nrf24_radio *radio);

/* Send 1–32 bytes. Static sends pad to payload_size and reject longer
 * input before changing radio state. Successful transmission returns 0. */
int crisp_nrf24_send(struct crisp_nrf24_radio *radio, const unsigned char *payload, int len);
int crisp_nrf24_send_no_ack(struct crisp_nrf24_radio *radio, const unsigned char *payload, int len);
int crisp_nrf24_write_ack_payload(struct crisp_nrf24_radio *radio, int pipe,
    const unsigned char *payload, int len);
int crisp_nrf24_available(const struct crisp_nrf24_radio *radio, int *pipe_out);
int crisp_nrf24_read_payload_width(const struct crisp_nrf24_radio *radio);
/* Dequeue one packet, copying up to max_len bytes and discarding the
 * rest of that packet. Return the number copied, 0 for an empty FIFO,
 * or a negative status. An empty FIFO leaves buf unchanged. */
int crisp_nrf24_read(const struct crisp_nrf24_radio *radio, unsigned char *buf, int max_len);

/* Diagnostics */
int crisp_nrf24_carrier_detect(const struct crisp_nrf24_radio *radio);
int crisp_nrf24_observe_tx(const struct crisp_nrf24_radio *radio, int *plos_out, int *arc_out);

/* Clean-room XN297 2.4 GHz packet framing helper (scrambling + bit-reversal +
 * CRC-16/CCITT) for nRF24L01+ interoperability. Returns frame/payload byte
 * count on success, -1 on invalid argument, -2 on CRC mismatch. */
int crisp_xn297_encode(const unsigned char *addr, int addr_len,
    const unsigned char *payload, int payload_len,
    unsigned char *out, int out_cap);
int crisp_xn297_decode(const unsigned char *frame, int frame_len, int addr_len,
    unsigned char *addr_out, unsigned char *payload_out, int payload_cap);

#endif

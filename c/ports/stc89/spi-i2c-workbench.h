/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#include <crisp/circuit_digital.h>
/* Keep the bus buffers and device state small enough for internal XRAM.
 * The two SPI devices share clock and data, with selects on P1.5/P1.0. */
#define CRISP_MEASURE_ADC
#define CRISP_MEASURE_LIGHT
#include <crisp/circuit_measurements.h>
#include "../../core/oled-init.h"

#ifdef __SDCC_mcs51
__xdata
#endif
unsigned char crisp_stc89_spi_frame[4];
extern void crisp_stc89_spi_shift(void);

static unsigned char spi_selected;
static unsigned char payload[2];
static unsigned lux;
static unsigned char lux_ready;

static void matrix_write(unsigned char reg, unsigned char octet)
{
    crisp_stc89_spi_frame[0] = 2;
    crisp_stc89_spi_frame[1] = reg;
    crisp_stc89_spi_frame[2] = octet;
    crisp_stc89_spi_shift();
}

static int ssd_command(int address, unsigned char value)
{
    payload[0] = 0;
    payload[1] = value;
    return crisp_stc89_i2c_exchange(address, payload, 2, 0, 0);
}

int clcircuit(int service, int a, int b, int c, int d)
{
    static const unsigned char matrix_registers[] = {12, 15, 9, 11, 10, 1, 2, 3, 4, 5, 6, 7, 8, 12};
    static const unsigned char matrix_values[] = {0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1};
    static const unsigned char mode = 0x10;
    static const unsigned char angle_register = 0x0c;
    static const unsigned char oled_sequence[] = CRISP_SSD1306_INIT_BYTES;
    int status;
    unsigned raw, quotient;
    unsigned char i;
    switch (service) {
    case CL_CIRCUIT_SPI_PINS:
        if (a != 2 || b != 3 || !((c == 5 && d == 127) || (c == 0 && d == 4))) return -1;
        drive(0x31, 1);
        drive(0x0c, 0);
        spi_selected = c == 5 ? 1 : 2;
        return 0;
    case CL_CIRCUIT_MATRIX_INIT:
        if (spi_selected != 1 || a < 0 || a > 15 || b || c || d) return -1;
        for (i = 0; i < sizeof(matrix_registers); ++i)
            matrix_write(matrix_registers[i], matrix_registers[i] == 10 ? (unsigned char)a : matrix_values[i]);
        return 0;
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_MATRIX_FILL:
        if (spi_selected != 1 || a < 0 || a > 255 || b || c || d) return -1;
        for (i = 1; i <= 8; ++i)
            matrix_write((unsigned char)i, (unsigned char)a);
        return 0;
    case CL_CIRCUIT_MATRIX_WRITE:
        if (spi_selected != 1 || a < 1 || a > 8 || b < 0 || b > 255 || c || d) return -1;
        matrix_write((unsigned char)a, (unsigned char)b);
        return 0;
    case CL_CIRCUIT_ADC_MV:
    case CL_CIRCUIT_ADC_READ:
        if (spi_selected != 2 || a < 0 || a > 7 || c || d) return -1;
        if (service == CL_CIRCUIT_ADC_MV ? b < 1 || b > 5500 : b != 1) return -1;
        crisp_stc89_spi_frame[0] = 3;
        crisp_stc89_spi_frame[1] = 1;
        crisp_stc89_spi_frame[2] = (unsigned char)(128 + a * 16);
        crisp_stc89_spi_frame[3] = 0;
        crisp_stc89_spi_shift();
        status = (crisp_stc89_spi_frame[2] & 3) * 256 + crisp_stc89_spi_frame[3];
        return service == CL_CIRCUIT_ADC_MV ? crisp_adc_scale_mv(status, b) : status;
    case CL_CIRCUIT_LIGHT_START:
    case CL_CIRCUIT_LIGHT_READ:
        lux_ready = 0;
        if (a != SCL || b != SDA || d || (c != 0x23 && c != 0x5c)) return -1;
        if (service == CL_CIRCUIT_LIGHT_START) {
            status = crisp_stc89_i2c_exchange(c, &mode, 1, 0, 0);
            return status ? status : wait_ms(180);
        }
        status = crisp_stc89_i2c_exchange(c, 0, 0, payload, 2);
        if (status) return status;
        raw = payload[0] * 256U + payload[1];
        quotient = raw / 6U;
        lux = quotient * 5U + ((raw - quotient * 6U) * 5U + 3U) / 6U;
        lux_ready = 1;
        return 0;
    case CL_CIRCUIT_LIGHT_LUX_PART:
        return crisp_circuit_lux_part(lux, lux_ready, a, b, c, d);
    case CL_CIRCUIT_LIGHT_BYTE:
        if (!lux_ready || a < 0 || a > 1 || b || c || d) return -1;
        return (int)(a ? lux >> 8 : lux & 255U);
    case CL_CIRCUIT_ANGLE_READ:
        if (a != SCL || b != SDA || c || d) return -1;
        status = crisp_stc89_i2c_exchange(0x36, &angle_register, 1, payload, 2);
        return status ? status : (payload[0] & 15) * 256 + payload[1];
    case CL_CIRCUIT_OLED_INIT:
        if (a != SCL || b != SDA || d || (c != 0x3c && c != 0x3d)) return -1;
        for (i = 0; i < sizeof(oled_sequence); ++i) {
            status = ssd_command(c, oled_sequence[i]);
            if (status) return status;
        }
        return 0;
    case CL_CIRCUIT_OLED_PUT:
        if (a != SCL * 128 + SDA || (b != 0x3c && b != 0x3d) || c < 0 || c >= 1024 || d < 0 || d > 255)
            return -1;
        status = ssd_command(b, (unsigned char)(0xb0 + c / 128));
        if (!status) status = ssd_command(b, (unsigned char)(c & 15));
        if (!status) status = ssd_command(b, (unsigned char)(0x10 + (c & 127) / 16));
        if (status) return status;
        payload[0] = 0x40;
        payload[1] = (unsigned char)d;
        return crisp_stc89_i2c_exchange(b, payload, 2, 0, 0);
    }
    return -1;
}

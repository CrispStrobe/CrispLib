/* SPDX-License-Identifier: MIT */
#define CRISP_DIGITAL_BITS
#include <crisp/circuit_digital.h>
#define CRISP_MEASURE_ADC
#include <crisp/circuit_measurements.h>
#include <crisp/spi_peripherals.h>

#define SPI_CLOCK 0x04
#define SPI_MOSI  0x08
#define SPI_MISO  0x10
#define SPI_CS    0x40

#ifdef __SDCC_mcs51
__xdata
#endif
unsigned char crisp_stc89_spi_frame[4];
extern void crisp_stc89_spi_shift(void);

static int spi_transfer(void *context, const unsigned char *output,
    unsigned char *input, int count)
{
    unsigned char i;
    (void)context;
    if (count < 1 || count > 3) return -1;
    crisp_stc89_spi_frame[0] = (unsigned char)count;
    for (i = 0; i < count; ++i) crisp_stc89_spi_frame[i + 1] = output[i];
    crisp_stc89_spi_shift();
    if (input)
        for (i = 0; i < count; ++i) input[i] = crisp_stc89_spi_frame[i + 1];
    return 0;
}

static struct crisp_spi_bus spi;

int clcircuit(int service, int a, int b, int c, int d)
{
    switch (service) {
    case CL_CIRCUIT_WAIT:
        return a < 0 || b || c || d ? -1 : wait_ms(a);
    case CL_CIRCUIT_SPI_PINS:
#ifdef CRISP_STC89_MAX7219
        if (d != 127) return -1;
#else
        if (d != 4) return -1;
#endif
        if (a != 2 || b != 3 || c != 6) return -1;
        drive(SPI_CS | SPI_MISO, 1);
        drive(SPI_CLOCK | SPI_MOSI, 0);
        spi.transfer = spi_transfer;
        return 0;
#ifdef CRISP_STC89_MAX7219
    case CL_CIRCUIT_MATRIX_INIT:
        return b || c || d ? -1 : crisp_max7219_init(&spi, a);
    case CL_CIRCUIT_DIGITAL_VALUE:
        return crisp_circuit_digital(a, b, c, d);
    case CL_CIRCUIT_MATRIX_FILL:
        return b || c || d ? -1 : crisp_max7219_fill(&spi, a);
    case CL_CIRCUIT_MATRIX_WRITE:
        return c || d ? -1 : crisp_max7219_write(&spi, a, b);
#else
    case CL_CIRCUIT_ADC_MV:
        if (b < 1 || b > 5500 || c || d) return -1;
        return crisp_adc_scale_mv(crisp_mcp3008_read(&spi, a, 1), b);
    case CL_CIRCUIT_ADC_READ:
        return c || d ? -1 : crisp_mcp3008_read(&spi, a, b);
#endif
    default:
        return -1;
    }
}

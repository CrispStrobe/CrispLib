/* SPDX-License-Identifier: MIT */
#include <crisp/base64_encode.h>
#include <crisp/calendar.h>
#include <crisp/ceildiv.h>
#include <crisp/gcd.h>
#include <crisp/base64.h>
#include <crisp/hex_encode.h>
#include <string.h>
#include <crisp/crc16.h>
#include <crisp/crc8.h>
#include <crisp/prng.h>
#include <crisp/hex.h>
#include <crisp/json.h>
#include <crisp/ini.h>
#include <crisp/q8.h>
#include <crisp/search.h>
#include <crisp/sort.h>
#include <stdio.h>

int main(void)
{
    cl_i16 samples[3];
    cl_u8 bytes[3];
    cl_u16 crc;
    cl_u8 found;
    cl_size position;
    static const cl_u8 encoded[] = "YXBwCmNvbmZpZwpbYXBwXQpjb25maWc9eyJzZWVkIjoiMDAwMSJ9";
    static const cl_u8 payload[] = "app\nconfig\n[app]\nconfig={\"seed\":\"0001\"}";
    cl_u8 transport[sizeof(encoded) - 1];
    cl_u8 request[39];
    cl_u8 config[15];
    cl_json_token tokens[3];
    cl_size written;
    cl_u8 text[6];
    int state;
    int i;

    if (cl_ceildiv(cl_prng_next(1), 16) != 11) return 1;
    if (cl_base64_encode(payload, sizeof(payload) - 1, transport, sizeof(transport), &written) != CL_OK ||
        written != sizeof(transport) || memcmp(transport, encoded, written) != 0)
        return 1;
    if (cl_base64_decode(transport, written, request, sizeof(request), &written) != CL_OK ||
        written != sizeof(request) || cl_crc16(request, written, &crc) != CL_OK || crc != 0x2a51)
        return 1;
    if (cl_ini_field(request, sizeof(request), sizeof(config), -1) != sizeof(config))
        return 1;
    for (i = 0; i < (int)sizeof(config); ++i) {
        int octet = cl_ini_field(request, sizeof(request), sizeof(config), i);
        if (octet < 0)
            return 1;
        config[i] = (cl_u8)octet;
    }
    if (cl_json_parse(config, sizeof(config), tokens, 3) != 3 ||
        tokens[2].kind != CL_JSON_STRING)
        return 1;
    if (cl_hex_decode(config + tokens[2].start, tokens[2].end - tokens[2].start,
                      bytes, 2, &written) != CL_OK || written != 2)
        return 1;
    if (crisp_crc8_update(crisp_crc8_update(0, bytes[0]), bytes[1]) != 7)
        return 1;
    if (cl_date_valid(1900, 2, cl_calendar_days(2000, 2)) ||
        cl_prng_next(cl_date_valid(2000, 2, 29)) != 171 ||
        cl_prng_next(cl_calendar_days(2000, 2)) != 4959)
        return 1;
    if (crisp_gcd(cl_prng_next(1), 72) != 9)
        return 1;
    state = bytes[0] * 256 + bytes[1];
    for (i = 0; i < 3; ++i) {
        state = cl_prng_next(state);
        samples[i] = (cl_i16)state;
    }
    if (cl_sort_i16(samples, 3, 0, 3) != CL_OK ||
        cl_i16_lower_bound(samples, 3, 5826, &position, &found) != CL_OK ||
        position != 1 || found != 1)
        return 1;
    for (i = 0; i < 3; ++i)
        bytes[i] = (cl_u8)cl_q8_mul_sat(samples[i], 128);
    if (cl_hex_encode(bytes, 3, text, sizeof(text), &written) != CL_OK ||
        cl_hex_decode(text, written, bytes, sizeof(bytes), &written) != CL_OK || written != 3)
        return 1;
    if (cl_crc16(bytes, written, &crc) != CL_OK || crc != 0xdb75)
        return 1;
    puts("C MODULES OK");
    return 0;
}

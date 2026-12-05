/* SPDX-License-Identifier: MIT */
#ifndef CRISP_INI_H
#define CRISP_INI_H

#define CL_INI_MAX_BYTES 127
#define CL_INI_MAX_NAME 31
#define CL_INI_INVALID (-1)
#define CL_INI_MISSING (-2)
#define CL_INI_NO_SPACE (-3)
#define CL_INI_RANGE (-4)

/* request = section + LF + key + LF + document. All lengths are in bytes.
 * The first matching value is selected after the whole document validates.
 * Lookup returns its length and copies exactly that many bytes on success.
 * Output may be disjoint from the request or start at the same address.
 * A zero capacity permits a null output and succeeds for an empty value.
 * Both APIs return a negative CL_INI_* error without writing output. */
int cl_ini_lookup(const unsigned char *request, int length,
                  unsigned char *output, int capacity);

/* field -1 asks for length; a zero-based field selects one value byte.
 * capacity has the same meaning on both APIs. */
int cl_ini_field(const unsigned char *request, int length, int capacity,
                 int field);

#endif

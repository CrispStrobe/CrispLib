/* SPDX-License-Identifier: MIT */
#ifndef CL_FRONTEND_INI_STAGE_H
#define CL_FRONTEND_INI_STAGE_H
#include <crisp/ini.h>

/* One request per single-threaded program. A failed write invalidates the
 * whole request until the caller begins again at index zero. */
static unsigned char cl_front_ini_request[127];
static int cl_front_ini_used;

static int cl_front_ini_put(long index, long byte)
{
    if (index == 0) cl_front_ini_used = 0;
    if (index < 0 || index >= (long)sizeof(cl_front_ini_request) ||
        index != cl_front_ini_used) {
        cl_front_ini_used = -1;
        return -4;
    }
    if (byte < 0 || byte > 255) {
        cl_front_ini_used = -1;
        return -1;
    }
    cl_front_ini_request[cl_front_ini_used++] = (unsigned char)byte;
    return 0;
}

static int cl_front_ini_field(long capacity, long field)
{
    if (cl_front_ini_used < 0 || capacity < 0 || capacity > 127 ||
        field < -1 || field > 126) return -4;
    return cl_ini_field(cl_front_ini_request, cl_front_ini_used, (int)capacity, (int)field);
}
#endif

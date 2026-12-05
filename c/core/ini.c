/* SPDX-License-Identifier: MIT */
#include <crisp/ini.h>
#include <stddef.h>

/* inih's stream parser uses these three freestanding ASCII operations. */
static int cl_ini_space(int c)
{
    return c == ' ' || c == '\t' || c == '\r' || c == '\n';
}

static const char *cl_ini_find_char(const char *s, int c)
{
    while (*s && *s != c)
        ++s;
    return *s == c ? s : NULL;
}

static int cl_ini_strlen(const char *s)
{
    int n = 0;
    while (s[n])
        ++n;
    return n;
}

#define INI_API static
#define INI_HANDLER_LINENO 0
#define INI_USE_STACK 1
#define INI_ALLOW_REALLOC 0
#define INI_ALLOW_MULTILINE 0
#define INI_ALLOW_BOM 0
#define INI_ALLOW_INLINE_COMMENTS 1
#define INI_INLINE_COMMENT_PREFIXES ";"
#define INI_START_COMMENT_PREFIXES ";#"
#define INI_ALLOW_NO_VALUE 0
#define INI_STOP_ON_FIRST_ERROR 1
#define INI_CALL_HANDLER_ON_NEW_SECTION 1
#define INI_MAX_LINE (CL_INI_MAX_BYTES + 1)
/* One extra byte distinguishes an overlong section after upstream truncation. */
#define INI_MAX_SECTION (CL_INI_MAX_NAME + 2)
#include "../../vendor/inih/ini.c"

struct cl_ini_query {
    const unsigned char *section;
    int section_length;
    const unsigned char *key;
    int key_length;
    const unsigned char *next;
    int remaining;
    const unsigned char *line_start;
    const char *line_copy;
    const unsigned char *match;
    int value_length;
};

static char *cl_ini_read_line(char *dest, int size, void *stream)
{
    struct cl_ini_query *q = (struct cl_ini_query *)stream;
    int n = 0;
    if (q->remaining == 0)
        return NULL;
    q->line_start = q->next;
    q->line_copy = dest;
    while (q->remaining && n < size - 1) {
        dest[n++] = (char)*q->next++;
        --q->remaining;
        if (dest[n - 1] == '\n')
            break;
    }
    dest[n] = '\0';
    return dest;
}

static int cl_ini_equal(const unsigned char *s, int n, const char *candidate)
{
    int i;
    for (i = 0; i < n; ++i) {
        if (s[i] != (unsigned char)candidate[i] || candidate[i] == '\0')
            return 0;
    }
    return candidate[n] == '\0';
}

static int cl_ini_entry(void *user, const char *section, const char *key,
                        const char *value)
{
    struct cl_ini_query *q = (struct cl_ini_query *)user;
    int n;
    if (cl_ini_strlen(section) > CL_INI_MAX_NAME)
        return 0;
    if (key == NULL)
        return 1;
    n = cl_ini_strlen(key);
    if (n == 0 || n > CL_INI_MAX_NAME)
        return 0;
    if (q->match == NULL && cl_ini_equal(q->section, q->section_length, section)
            && cl_ini_equal(q->key, q->key_length, key)) {
        /* inih trims the scratch line in place. Its value still indexes the
         * corresponding bytes of the original request, including empty values. */
        q->match = q->line_start + (value - q->line_copy);
        q->value_length = cl_ini_strlen(value);
    }
    return 1;
}

static int cl_ini_locate(struct cl_ini_query *q, const unsigned char *request,
                         int length, int capacity)
{
    int i, first = -1, second = -1;
    if (length < 0 || length > CL_INI_MAX_BYTES || capacity < 0 ||
        capacity > CL_INI_MAX_BYTES || (request == NULL && length != 0))
        return CL_INI_RANGE;
    for (i = 0; i < length; ++i) {
        unsigned int c = request[i];
        if (c == '\n') {
            if (first < 0)
                first = i;
            else if (second < 0)
                second = i;
        } else if (c != '\t' && !(c == '\r' && second >= 0) &&
                   (c < 32 || c > 126)) {
            return CL_INI_INVALID;
        }
    }
    if (first < 0 || first > CL_INI_MAX_NAME || second <= first + 1 ||
        second - first - 1 > CL_INI_MAX_NAME)
        return CL_INI_INVALID;
    q->section = request;
    q->section_length = first;
    q->key = request + first + 1;
    q->key_length = second - first - 1;
    q->next = request + second + 1;
    q->remaining = length - second - 1;
    q->match = NULL;
    if (ini_parse_stream(cl_ini_read_line, q, cl_ini_entry, q))
        return CL_INI_INVALID;
    if (q->match == NULL)
        return CL_INI_MISSING;
    if (q->value_length > capacity)
        return CL_INI_NO_SPACE;
    return q->value_length;
}

int cl_ini_field(const unsigned char *request, int length, int capacity,
                 int field)
{
    struct cl_ini_query q;
    int n;
    if (field < -1 || field >= CL_INI_MAX_BYTES)
        return CL_INI_RANGE;
    n = cl_ini_locate(&q, request, length, capacity);
    if (n < 0 || field == -1)
        return n;
    if (field >= n)
        return CL_INI_RANGE;
    return q.match[field];
}

int cl_ini_lookup(const unsigned char *request, int length,
                  unsigned char *output, int capacity)
{
    struct cl_ini_query q;
    int i, n;
    if (capacity > 0 && output == NULL)
        return CL_INI_RANGE;
    n = cl_ini_locate(&q, request, length, capacity);
    for (i = 0; i < n; ++i)
        output[i] = q.match[i];
    return n;
}

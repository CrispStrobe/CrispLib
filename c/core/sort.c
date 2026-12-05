/* SPDX-License-Identifier: MIT */
#include <crisp/sort.h>

int cl_sort_i16_after(int left, int right)
{
    /* The ACK 8080 signed compare can overflow for opposite-sign operands.
     * Resolve that case first so the final comparison stays within range. */
    if (left < 0 && right >= 0)
        return 0;
    if (left >= 0 && right < 0)
        return 1;
    return left > right;
}

/* Restore a max heap, moving the root down until both children fit below it.
 * Testing root < length / 2 before doubling keeps indices in range on EM22. */
static void sift_down(cl_i16 *heap, cl_size length, cl_size root)
{
    cl_i16 value = heap[root];
    cl_size child;
    while (root < length / 2) {
        child = 2 * root + 1;
        if (child + 1 < length && cl_sort_i16_after(heap[child + 1], heap[child]))
            ++child;
        if (!cl_sort_i16_after(heap[child], value))
            break;
        heap[root] = heap[child];
        root = child;
    }
    heap[root] = value;
}

cl_status cl_sort_i16(cl_i16 *values, cl_size count, cl_size first, cl_size limit)
{
    cl_size length, root;
    cl_i16 top;
    if (count > CL_SORT_MAX_COUNT || first > limit || limit > count ||
        (values == NULL && count != 0))
        return CL_INVALID_ARGUMENT;
    length = limit - first;
    if (length < 2)
        return CL_OK;
    values += first;
    root = length / 2;
    while (root > 0) {
        --root;
        sift_down(values, length, root);
    }
    while (length > 1) {
        --length;
        top = values[0];
        values[0] = values[length];
        values[length] = top;
        sift_down(values, length, 0);
    }
    return CL_OK;
}

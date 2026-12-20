#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "../vendor/swif-codec/src/swif_coding_coefficients.h"
#include "../vendor/swif-codec/src/swif_symbol.h"

enum {
    FECMOQ_SWIF_OK = 0,
    FECMOQ_SWIF_EINVAL = -1,
    FECMOQ_SWIF_ECODEC = -2,
};

static int validate_common(uint32_t k, uint32_t n) {
    if (k < 1 || n < 1) {
        return FECMOQ_SWIF_EINVAL;
    }
    return FECMOQ_SWIF_OK;
}

int fecmoq_swif_coefs(uint32_t k, uint32_t m, uint8_t *out) {
    uint32_t j;
    if (k < 1 || k > 65535u) {
        return FECMOQ_SWIF_EINVAL;
    }
    if (k + m > 256u) {
        return FECMOQ_SWIF_EINVAL;
    }
    if (m > 0 && out == NULL) {
        return FECMOQ_SWIF_EINVAL;
    }
    for (j = 0; j < m; ++j) {
        size_t off = (size_t)j * (size_t)k;
        if (swif_rlc_generate_coding_coefficients((uint16_t)j, out + off, (uint16_t)k, 15, 8) != 0) {
            return FECMOQ_SWIF_ECODEC;
        }
    }
    return FECMOQ_SWIF_OK;
}

int fecmoq_swif_encode(uint32_t k, uint32_t m, uint32_t n, const uint8_t *src, uint8_t *out) {
    uint8_t *row = NULL;
    uint32_t i, j;
    int rc;
    rc = validate_common(k, n);
    if (rc != 0) {
        return rc;
    }
    if (k + m > 256) {
        return FECMOQ_SWIF_EINVAL;
    }
    if (src == NULL || (m > 0 && out == NULL)) {
        return FECMOQ_SWIF_EINVAL;
    }
    if (m == 0) {
        return FECMOQ_SWIF_OK;
    }
    row = (uint8_t *)malloc(k);
    if (row == NULL) {
        return FECMOQ_SWIF_ECODEC;
    }
    for (j = 0; j < m; ++j) {
        uint8_t *dst = out + (j * n);
        memset(dst, 0, n);
        if (swif_rlc_generate_coding_coefficients((uint16_t)j, row, (uint16_t)k, 15, 8) != 0) {
            free(row);
            return FECMOQ_SWIF_ECODEC;
        }
        for (i = 0; i < k; ++i) {
            symbol_add_scaled(dst, row[i], (void *)(src + (i * n)), n);
        }
    }
    free(row);
    return FECMOQ_SWIF_OK;
}

static uint32_t rank_of(uint8_t *mat, uint32_t rows, uint32_t cols) {
    uint32_t r = 0;
    uint32_t c;
    for (c = 0; c < cols && r < rows; ++c) {
        uint32_t pivot = r;
        uint32_t i;
        while (pivot < rows && mat[pivot * cols + c] == 0) {
            pivot++;
        }
        if (pivot == rows) {
            continue;
        }
        if (pivot != r) {
            uint32_t j;
            for (j = c; j < cols; ++j) {
                uint8_t tmp = mat[r * cols + j];
                mat[r * cols + j] = mat[pivot * cols + j];
                mat[pivot * cols + j] = tmp;
            }
        }
        for (i = r + 1; i < rows; ++i) {
            uint8_t a = mat[i * cols + c];
            uint8_t piv = mat[r * cols + c];
            uint32_t j;
            if (a == 0) {
                continue;
            }
            a = gf256_mul(a, gf256_inv(piv));
            for (j = c; j < cols; ++j) {
                mat[i * cols + j] ^= gf256_mul(a, mat[r * cols + j]);
            }
        }
        r++;
    }
    return r;
}

static int solve_gf256(uint8_t *a, uint8_t *b, uint32_t e, uint32_t n) {
    uint32_t col;
    for (col = 0; col < e; ++col) {
        uint32_t pivot = col;
        uint32_t j, i;
        while (pivot < e && a[pivot * e + col] == 0) {
            pivot++;
        }
        if (pivot == e) {
            return -1;
        }
        if (pivot != col) {
            for (j = 0; j < e; ++j) {
                uint8_t t = a[col * e + j];
                a[col * e + j] = a[pivot * e + j];
                a[pivot * e + j] = t;
            }
            for (j = 0; j < n; ++j) {
                uint8_t t = b[col * n + j];
                b[col * n + j] = b[pivot * n + j];
                b[pivot * n + j] = t;
            }
        }
        {
            uint8_t invp = gf256_inv(a[col * e + col]);
            for (j = col; j < e; ++j) {
                a[col * e + j] = gf256_mul(a[col * e + j], invp);
            }
            for (j = 0; j < n; ++j) {
                b[col * n + j] = gf256_mul(b[col * n + j], invp);
            }
        }
        for (i = 0; i < e; ++i) {
            uint8_t factor = a[i * e + col];
            if (i == col || factor == 0) {
                continue;
            }
            for (j = col; j < e; ++j) {
                a[i * e + j] ^= gf256_mul(factor, a[col * e + j]);
            }
            for (j = 0; j < n; ++j) {
                b[i * n + j] ^= gf256_mul(factor, b[col * n + j]);
            }
        }
    }
    return 0;
}

int fecmoq_swif_decode(uint32_t k, uint32_t n, const uint8_t *present_mask, const uint8_t *src, uint32_t n_repair,
                       const uint32_t *repair_keys, const uint8_t *repair, uint8_t *out, uint8_t *recovered_mask) {
    uint32_t i, r, need = 0;
    uint32_t *missing = NULL;
    uint8_t *coef_rows = NULL;
    uint8_t *a = NULL;
    uint8_t *b = NULL;
    uint8_t *row_full = NULL;
    uint32_t selected = 0;
    int rc;

    rc = validate_common(k, n);
    if (rc != 0) {
        return rc;
    }
    if (k > 65535u || k + n_repair > 256u) {
        return FECMOQ_SWIF_EINVAL;
    }
    if (present_mask == NULL || src == NULL || out == NULL || recovered_mask == NULL) {
        return FECMOQ_SWIF_EINVAL;
    }
    if (n_repair > 0 && (repair_keys == NULL || repair == NULL)) {
        return FECMOQ_SWIF_EINVAL;
    }
    for (r = 0; r < n_repair; ++r) {
        uint32_t rr;
        if (repair_keys[r] > 65535u) {
            return FECMOQ_SWIF_EINVAL;
        }
        for (rr = 0; rr < r; ++rr) {
            if (repair_keys[rr] == repair_keys[r]) {
                return FECMOQ_SWIF_EINVAL;
            }
        }
    }
    memset(recovered_mask, 0, k);
    memset(out, 0, (size_t)k * n);
    for (i = 0; i < k; ++i) {
        if (!present_mask[i]) {
            need++;
        }
    }
    if (need == 0) {
        return FECMOQ_SWIF_OK;
    }

    if (n_repair < need) {
        return FECMOQ_SWIF_OK;
    }
    missing = (uint32_t *)malloc(sizeof(uint32_t) * need);
    coef_rows = (uint8_t *)malloc((size_t)need * need);
    a = (uint8_t *)malloc((size_t)need * need);
    b = (uint8_t *)malloc((size_t)need * n);
    row_full = (uint8_t *)malloc(k);
    if (missing == NULL || coef_rows == NULL || a == NULL || b == NULL || row_full == NULL) {
        rc = FECMOQ_SWIF_ECODEC;
        goto done;
    }
    {
        uint32_t mi = 0;
        for (i = 0; i < k; ++i) {
            if (!present_mask[i]) {
                missing[mi++] = i;
            }
        }
    }

    for (r = 0; r < n_repair && selected < need; ++r) {
        uint32_t c;
        uint8_t *cand = (uint8_t *)malloc((size_t)(selected + 1) * need);
        if (cand == NULL) {
            rc = FECMOQ_SWIF_ECODEC;
            goto done;
        }
        if (swif_rlc_generate_coding_coefficients((uint16_t)repair_keys[r], row_full, (uint16_t)k, 15, 8) != 0) {
            free(cand);
            rc = FECMOQ_SWIF_ECODEC;
            goto done;
        }
        memcpy(cand, coef_rows, (size_t)selected * need);
        for (c = 0; c < need; ++c) {
            cand[selected * need + c] = row_full[missing[c]];
        }
        if (rank_of(cand, selected + 1, need) > selected) {
            uint8_t *dst_a = coef_rows + (size_t)selected * need;
            uint8_t *dst_b = b + (size_t)selected * n;
            for (c = 0; c < need; ++c) {
                dst_a[c] = row_full[missing[c]];
            }
            memcpy(dst_b, repair + (size_t)r * n, n);
            for (i = 0; i < k; ++i) {
                if (present_mask[i]) {
                    uint8_t coef = row_full[i];
                    if (coef == 0) {
                        continue;
                    }
                    for (c = 0; c < n; ++c) {
                        dst_b[c] ^= gf256_mul(coef, src[(size_t)i * n + c]);
                    }
                }
            }
            selected++;
        }
        free(cand);
    }
    if (selected < need) {
        rc = FECMOQ_SWIF_OK;
        goto done;
    }
    memcpy(a, coef_rows, (size_t)need * need);
    if (solve_gf256(a, b, need, n) != 0) {
        rc = FECMOQ_SWIF_OK;
        goto done;
    }
    for (i = 0; i < need; ++i) {
        uint32_t idx = missing[i];
        memcpy(out + (size_t)idx * n, b + (size_t)i * n, n);
        recovered_mask[idx] = 1;
    }

done:
    free(missing);
    free(coef_rows);
    free(a);
    free(b);
    free(row_full);
    if (rc != 0) {
        return rc;
    }
    return FECMOQ_SWIF_OK;
}

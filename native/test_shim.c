#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../vendor/swif-codec/src/swif_api.h"
#include "../vendor/swif-codec/src/swif_coding_coefficients.h"
#include "../vendor/swif-codec/src/swif_rlc_api.h"
#include "../vendor/swif-codec/src/swif_symbol.h"

int fecmoq_swif_coefs(uint32_t k, uint32_t m, uint8_t *out);
int fecmoq_swif_encode(uint32_t k, uint32_t m, uint32_t n, const uint8_t *src, uint8_t *out);
int fecmoq_swif_decode(uint32_t k, uint32_t n, const uint8_t *present_mask, const uint8_t *src, uint32_t n_repair,
                       const uint32_t *repair_keys, const uint8_t *repair, uint8_t *out, uint8_t *recovered_mask);

static void die(const char *msg) {
    fprintf(stderr, "FAIL: %s\n", msg);
    exit(1);
}

static uint32_t xorshift32(uint32_t *s) {
    uint32_t x = *s;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *s = x;
    return x;
}

static void fill_random(uint8_t *buf, size_t n, uint32_t *seed) {
    size_t i;
    for (i = 0; i < n; ++i) {
        buf[i] = (uint8_t)(xorshift32(seed) & 0xFFu);
    }
}

static int all_equal(const uint8_t *a, const uint8_t *b, size_t n) {
    return memcmp(a, b, n) == 0;
}

static void write_golden_json(const char *path) {
    uint32_t ks[] = {1, 2, 3, 10, 130};
    uint32_t m = 4;
    size_t j;
    FILE *f = fopen(path, "w");
    if (f == NULL) {
        die("cannot create golden json");
    }
    fprintf(f, "{\n  \"cases\": [\n");
    for (j = 0; j < sizeof(ks) / sizeof(ks[0]); ++j) {
        uint32_t k = ks[j];
        uint8_t *rows = (uint8_t *)malloc((size_t)m * k);
        uint32_t key;
        if (rows == NULL) {
            fclose(f);
            die("oom rows");
        }
        if (fecmoq_swif_coefs(k, m, rows) != 0) {
            fclose(f);
            free(rows);
            die("fecmoq_swif_coefs failed");
        }
        for (key = 0; key < m; ++key) {
            uint32_t c;
            fprintf(f, "    {\"key\": %u, \"k\": %u, \"coefficients\": [", key, k);
            for (c = 0; c < k; ++c) {
                fprintf(f, "%u%s", (unsigned)rows[(size_t)key * k + c], (c + 1 == k) ? "" : ", ");
            }
            fprintf(f, "]}%s\n", (j + 1 == sizeof(ks) / sizeof(ks[0]) && key + 1 == m) ? "" : ",");
        }
        free(rows);
    }
    fprintf(f, "  ]\n}\n");
    fclose(f);
}

static void test_coeff_golden_and_nozero_and_prefix(void) {
    uint32_t keys[] = {0, 1, 2, 127, 255};
    uint32_t ks[] = {1, 2, 3, 10, 130};
    uint32_t m = 4;
    size_t i, j;

    for (j = 0; j < sizeof(ks) / sizeof(ks[0]); ++j) {
        uint32_t k = ks[j];
        uint8_t *got_all = (uint8_t *)malloc((size_t)m * k);
        uint8_t *ref = (uint8_t *)malloc(k);
        uint32_t key;
        if (got_all == NULL || ref == NULL) {
            die("oom coeff");
        }
        if (fecmoq_swif_coefs(k, m, got_all) != 0) {
            die("fecmoq_swif_coefs failed");
        }
        for (key = 0; key < m; ++key) {
            uint32_t c;
            if (swif_rlc_generate_coding_coefficients((uint16_t)key, ref, (uint16_t)k, 15, 8) != 0) {
                die("swif_rlc_generate_coding_coefficients failed");
            }
            if (!all_equal(got_all + (size_t)key * k, ref, k)) {
                die("coefficient mismatch against direct call");
            }
            for (c = 0; c < k; ++c) {
                if (got_all[(size_t)key * k + c] == 0) {
                    die("zero coefficient with dt=15");
                }
            }
        }
        free(got_all);
        free(ref);
    }

    for (i = 0; i < sizeof(keys) / sizeof(keys[0]); ++i) {
        uint8_t big[130];
        uint8_t small[20];
        uint32_t c;
        if (swif_rlc_generate_coding_coefficients((uint16_t)keys[i], big, 130, 15, 8) != 0) {
            die("prefix big failed");
        }
        if (swif_rlc_generate_coding_coefficients((uint16_t)keys[i], small, 20, 15, 8) != 0) {
            die("prefix small failed");
        }
        for (c = 0; c < 20; ++c) {
            if (big[c] != small[c]) {
                die("prefix property failed");
            }
        }
    }
}

static void test_roundtrip(void) {
    uint32_t kvals[] = {1, 2, 10, 130};
    uint32_t nvals[] = {1, 7, 1100};
    uint32_t seed = 0x1234abcd;
    size_t ik, in;

    for (ik = 0; ik < sizeof(kvals) / sizeof(kvals[0]); ++ik) {
        for (in = 0; in < sizeof(nvals) / sizeof(nvals[0]); ++in) {
            uint32_t k = kvals[ik];
            uint32_t n = nvals[in];
            uint32_t emax = k < 8 ? k : 8;
            uint32_t trial;
            for (trial = 0; trial < 4; ++trial) {
                uint32_t e;
                uint8_t *src = (uint8_t *)malloc((size_t)k * n);
                if (src == NULL) {
                    die("oom src");
                }
                fill_random(src, (size_t)k * n, &seed);
                for (e = 0; e <= emax; ++e) {
                    uint32_t m = e + 2;
                    uint8_t *rep;
                    uint8_t *present_mask;
                    uint8_t *known_src;
                    uint8_t *out;
                    uint8_t *recovered_mask;
                    uint32_t *keys;
                    uint32_t i;
                    if (k + m > 256) {
                        continue;
                    }
                    rep = (uint8_t *)malloc((size_t)m * n);
                    present_mask = (uint8_t *)malloc(k);
                    known_src = (uint8_t *)malloc((size_t)k * n);
                    out = (uint8_t *)malloc((size_t)k * n);
                    recovered_mask = (uint8_t *)malloc(k);
                    keys = (uint32_t *)malloc(m * sizeof(uint32_t));
                    if (rep == NULL || present_mask == NULL || known_src == NULL || out == NULL ||
                        recovered_mask == NULL || keys == NULL) {
                        die("oom roundtrip");
                    }
                    if (fecmoq_swif_encode(k, m, n, src, rep) != 0) {
                        die("encode failed");
                    }
                    memcpy(known_src, src, (size_t)k * n);
                    memset(present_mask, 1, k);
                    for (i = 0; i < e; ++i) {
                        uint32_t pos = xorshift32(&seed) % k;
                        while (present_mask[pos] == 0) {
                            pos = (pos + 1) % k;
                        }
                        present_mask[pos] = 0;
                        memset(known_src + (size_t)pos * n, 0, n);
                    }
                    for (i = 0; i < m; ++i) {
                        keys[i] = i;
                    }
                    if (fecmoq_swif_decode(k, n, present_mask, known_src, m, keys, rep, out, recovered_mask) != 0) {
                        die("decode failed");
                    }
                    for (i = 0; i < k; ++i) {
                        if (!present_mask[i]) {
                            if (!recovered_mask[i]) {
                                die("missing symbol not recovered");
                            }
                            if (!all_equal(out + (size_t)i * n, src + (size_t)i * n, n)) {
                                die("recovered symbol mismatch");
                            }
                        }
                    }
                    free(rep);
                    free(present_mask);
                    free(known_src);
                    free(out);
                    free(recovered_mask);
                    free(keys);
                }
                free(src);
            }
        }
    }
}

static void test_roundtrip_arbitrary_keys(void) {
    uint32_t kvals[] = {20, 130};
    uint32_t n = 64;
    uint32_t seed = 0x33557799u;
    size_t ik;
    for (ik = 0; ik < sizeof(kvals) / sizeof(kvals[0]); ++ik) {
        uint32_t k = kvals[ik];
        uint32_t emax = k < 20 ? k : 20;
        uint8_t *src = (uint8_t *)malloc((size_t)k * n);
        uint8_t *known_src = (uint8_t *)malloc((size_t)k * n);
        uint8_t *present = (uint8_t *)malloc(k);
        uint8_t *out = (uint8_t *)malloc((size_t)k * n);
        uint8_t *rec = (uint8_t *)malloc(k);
        uint32_t m = 64;
        uint8_t *rep = (uint8_t *)malloc((size_t)m * n);
        uint32_t *keys = (uint32_t *)malloc(m * sizeof(uint32_t));
        uint8_t *rep_perm = (uint8_t *)malloc((size_t)m * n);
        uint32_t e;
        if (!src || !known_src || !present || !out || !rec || !rep || !keys || !rep_perm) die("oom arbitrary");
        if (k + m > 256) die("bad m for arbitrary");
        fill_random(src, (size_t)k * n, &seed);
        if (fecmoq_swif_encode(k, m, n, src, rep) != 0) die("encode arbitrary failed");
        for (e = 1; e <= emax; ++e) {
            uint32_t i;
            memcpy(known_src, src, (size_t)k * n);
            memset(present, 1, k);
            for (i = 0; i < e; ++i) {
                uint32_t pos = (7 + i * 13 + seed) % k;
                while (!present[pos]) pos = (pos + 1) % k;
                present[pos] = 0;
                memset(known_src + (size_t)pos * n, 0, n);
            }
            for (i = 0; i < m; ++i) keys[i] = i;
            for (i = m - 1; i > 0; --i) { /* shuffle for arbitrary subset order */
                uint32_t j = xorshift32(&seed) % (i + 1);
                uint32_t t = keys[i];
                keys[i] = keys[j];
                keys[j] = t;
            }
            for (i = 0; i < m; ++i) {
                memcpy(rep_perm + (size_t)i * n, rep + (size_t)keys[i] * n, n);
            }
            if (fecmoq_swif_decode(k, n, present, known_src, m, keys, rep_perm, out, rec) != 0) {
                die("decode arbitrary failed");
            }
            for (i = 0; i < k; ++i) {
                if (!present[i]) {
                    if (!rec[i]) die("arbitrary key subset did not recover");
                    if (!all_equal(out + (size_t)i * n, src + (size_t)i * n, n)) {
                        die("arbitrary key subset recovered mismatch");
                    }
                }
            }
        }
        free(src);
        free(known_src);
        free(present);
        free(out);
        free(rec);
        free(rep);
        free(rep_perm);
        free(keys);
    }
}

typedef struct partial_ctx {
    uint32_t n;
    uint8_t got3;
    uint8_t got4;
    uint8_t p3[64];
    uint8_t p4[64];
} partial_ctx_t;

static void partial_decoded_cb(void *context, void *new_symbol_buf, esi_t esi) {
    partial_ctx_t *ctx = (partial_ctx_t *)context;
    if (esi == 2) {
        memcpy(ctx->p3, new_symbol_buf, ctx->n);
        ctx->got3 = 1;
    }
    if (esi == 3) {
        memcpy(ctx->p4, new_symbol_buf, ctx->n);
        ctx->got4 = 1;
    }
}

static void test_partial_decoding_direct_swif(void) {
    const uint32_t k = 4;
    const uint32_t n = 64;
    uint8_t src[k * n];
    uint8_t repair1[n], repair2[n];
    uint8_t c3[3], c4[4];
    swif_decoder_t *dec;
    partial_ctx_t ctx;
    uint32_t i;
    uint32_t seed = 0xdeadbeef;

    fill_random(src, sizeof(src), &seed);
    memset(repair1, 0, sizeof(repair1));
    memset(repair2, 0, sizeof(repair2));
    if (swif_rlc_generate_coding_coefficients(7, c3, 3, 15, 8) != 0) {
        die("coeff gen c3 failed");
    }
    if (swif_rlc_generate_coding_coefficients(9, c4, 4, 15, 8) != 0) {
        die("coeff gen c4 failed");
    }
    for (i = 0; i < 3; ++i) {
        symbol_add_scaled(repair1, c3[i], src + (size_t)i * n, n);
    }
    for (i = 0; i < 4; ++i) {
        symbol_add_scaled(repair2, c4[i], src + (size_t)i * n, n);
    }

    dec = swif_rlc_decoder_create(SWIF_CODEPOINT_RLC_GF_256_FULL_DENSITY_CODEC, 0, n, k, k);
    if (dec == NULL) {
        die("decoder create failed");
    }
    memset(&ctx, 0, sizeof(ctx));
    ctx.n = n;
    if (swif_rlc_decoder_set_callback_functions(dec, NULL, NULL, partial_decoded_cb, &ctx) != SWIF_STATUS_OK) {
        die("set callbacks failed");
    }
    if (swif_rlc_decoder_decode_with_new_source_symbol(dec, src + 0 * n, 0) != SWIF_STATUS_OK ||
        swif_rlc_decoder_decode_with_new_source_symbol(dec, src + 1 * n, 1) != SWIF_STATUS_OK) {
        die("feed known source failed");
    }

    if (swif_rlc_decoder_reset_coding_window(dec) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 0) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 1) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 2) != SWIF_STATUS_OK ||
        swif_rlc_decoder_generate_coding_coefs(dec, 7, 0) != SWIF_STATUS_OK ||
        swif_rlc_decoder_decode_with_new_repair_symbol(dec, repair1, 0) != SWIF_STATUS_OK) {
        die("first repair decode failed");
    }
    if (!ctx.got3) {
        die("P3 not recovered from first repair");
    }
    if (!all_equal(ctx.p3, src + 2 * n, n)) {
        die("P3 mismatch");
    }

    if (swif_rlc_decoder_reset_coding_window(dec) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 0) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 1) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 2) != SWIF_STATUS_OK ||
        swif_rlc_decoder_add_source_symbol_to_coding_window(dec, 3) != SWIF_STATUS_OK ||
        swif_rlc_decoder_generate_coding_coefs(dec, 9, 0) != SWIF_STATUS_OK ||
        swif_rlc_decoder_decode_with_new_repair_symbol(dec, repair2, 0) != SWIF_STATUS_OK) {
        die("second repair decode failed");
    }
    if (!ctx.got4 || !all_equal(ctx.p4, src + 3 * n, n)) {
        die("P4 not recovered or mismatch");
    }

    swif_rlc_decoder_release(dec);
}

static void test_invalid_arguments(void) {
    uint8_t coef_buf[256];
    uint8_t mask[1] = {1};
    uint8_t src[1] = {0};
    uint8_t out[1] = {0};
    uint8_t rec[1] = {0};
    uint32_t key_ok = 0;
    uint32_t key_bad = 65536u;

    if (fecmoq_swif_coefs(0, 1, coef_buf) >= 0) die("expected k=0 failure");
    if (fecmoq_swif_coefs(300, 1, coef_buf) >= 0) die("expected k>256-ish coefs failure");
    if (fecmoq_swif_coefs(70000u, 1, coef_buf) >= 0) die("expected k>65535 failure");
    if (fecmoq_swif_coefs(200, 57, coef_buf) >= 0) die("expected k+m>256 failure");
    if (fecmoq_swif_encode(1, 0, 0, src, out) >= 0) die("expected n=0 failure");
    if (fecmoq_swif_encode(1, 1, 1, NULL, out) >= 0) die("expected null src failure");
    if (fecmoq_swif_decode(300, 1, mask, src, 0, NULL, NULL, out, rec) >= 0) die("expected decode k+n_repair>256 failure");
    if (fecmoq_swif_decode(70000u, 1, mask, src, 0, NULL, NULL, out, rec) >= 0) die("expected decode k>65535 failure");
    if (fecmoq_swif_decode(1, 1, mask, src, 1, &key_bad, out, out, rec) >= 0) die("expected bad key failure");
    if (fecmoq_swif_decode(1, 1, NULL, src, 1, &key_ok, out, out, rec) >= 0) die("expected null mask failure");
}

static void test_too_few_and_duplicate_keys(void) {
    uint32_t k = 10, n = 32, m = 4;
    uint8_t src[10 * 32];
    uint8_t rep[4 * 32];
    uint8_t known[10 * 32];
    uint8_t present[10];
    uint8_t out[10 * 32];
    uint8_t rec[10];
    uint32_t keys[4] = {0, 1, 1, 3};
    uint32_t seed = 0xabcdef01u;
    uint32_t i;
    fill_random(src, sizeof(src), &seed);
    if (fecmoq_swif_encode(k, m, n, src, rep) != 0) die("encode for duplicate test failed");
    memcpy(known, src, sizeof(src));
    memset(present, 1, sizeof(present));
    for (i = 0; i < 5; ++i) {
        present[i] = 0;
        memset(known + (size_t)i * n, 0, n);
    }
    if (fecmoq_swif_decode(k, n, present, known, m, keys, rep, out, rec) >= 0) {
        die("expected duplicate key failure");
    }
    keys[0] = 0; keys[1] = 1; keys[2] = 2; keys[3] = 3;
    if (fecmoq_swif_decode(k, n, present, known, m, keys, rep, out, rec) != 0) {
        die("too-few repair decode failed unexpectedly");
    }
    for (i = 0; i < k; ++i) {
        if (rec[i]) {
            die("too-few repair should not recover");
        }
    }
}

int main(int argc, char **argv) {
    if (argc == 3 && strcmp(argv[1], "--write-golden") == 0) {
        write_golden_json(argv[2]);
        return 0;
    }
    test_coeff_golden_and_nozero_and_prefix();
    test_roundtrip();
    test_roundtrip_arbitrary_keys();
    test_partial_decoding_direct_swif();
    test_invalid_arguments();
    test_too_few_and_duplicate_keys();
    printf("OK: native SWIF shim tests passed\n");
    return 0;
}

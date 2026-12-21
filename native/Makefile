CC ?= cc

SWIF_SRC_DIR := ../vendor/swif-codec/src
OUT_LIB := libfecmoq_swif.so

SWIF_SRCS := \
	$(SWIF_SRC_DIR)/swif_api.c \
	$(SWIF_SRC_DIR)/swif_prng.c \
	$(SWIF_SRC_DIR)/swif_coding_coefficients.c \
	$(SWIF_SRC_DIR)/swif_symbol.c

CFLAGS_COMMON := -fPIC -O3 -std=gnu99 -Wall -Wextra -I$(SWIF_SRC_DIR)
LDFLAGS_SHARED := -shared
SAN_FLAGS := -fsanitize=address,undefined -fno-omit-frame-pointer

.PHONY: all clean test

all: $(OUT_LIB)

$(OUT_LIB): fecmoq_swif.c $(SWIF_SRCS)
	$(CC) $(CFLAGS_COMMON) $(LDFLAGS_SHARED) -o $@ $^

test: test_shim
	ASAN_OPTIONS=detect_leaks=1 ./test_shim
	@tmp="$$(mktemp)"; \
	./test_shim --write-golden "$$tmp"; \
	cmp -s golden/swif_coefs.json "$$tmp"; \
	rm -f "$$tmp"

test_shim: test_shim.c fecmoq_swif.c $(SWIF_SRCS)
	$(CC) $(CFLAGS_COMMON) $(SAN_FLAGS) -o $@ $^

clean:
	rm -f $(OUT_LIB) test_shim

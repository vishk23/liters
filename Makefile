# liters build helpers.
#
# `make oracle` builds the Go reference binaries used by the interop test
# suite ("the oracle"): the litestream CLI from reference/litestream and the
# ltx CLI at the exact version litestream pins. Tests locate them via
# LITERS_ORACLE_DIR (defaults to target/oracle) and skip if absent.

ORACLE_DIR := $(CURDIR)/target/oracle
LITESTREAM := $(ORACLE_DIR)/litestream
LTX_CLI    := $(ORACLE_DIR)/ltx
HELPER     := $(ORACLE_DIR)/oracle-helper
LTX_VERSION := v0.5.1

.PHONY: oracle test test-system-sqlite clean-oracle

oracle: $(LITESTREAM) $(LTX_CLI) $(HELPER)

$(HELPER): tests/oracle-helper/main.go tests/oracle-helper/go.mod
	mkdir -p $(ORACLE_DIR)
	cd tests/oracle-helper && go build -o $(HELPER) .

$(LITESTREAM): $(wildcard reference/litestream/*.go) reference/litestream/go.mod
	mkdir -p $(ORACLE_DIR)
	cd reference/litestream && go build -o $(LITESTREAM) ./cmd/litestream

$(LTX_CLI):
	mkdir -p $(ORACLE_DIR)
	GOBIN=$(ORACLE_DIR) go install github.com/superfly/ltx/cmd/ltx@$(LTX_VERSION)

test: oracle
	LITERS_ORACLE_DIR=$(ORACLE_DIR) cargo test --workspace

# The other SQLite linkage. `bundled-sqlite` is on by default, so `test` above
# compiles the amalgamation and nothing in it exercises the platform
# libsqlite3 that an embedder sharing a process with another SQLite -- an iOS
# app on GRDB -- is required to link instead.
#
# The package selection is load-bearing, not a shortcut. `ltx`, `liters-wal`
# and `liters-storage` each dev-depend on `rusqlite = { features =
# ["bundled"] }` to keep their own fixtures hermetic, and cargo unions
# features across the whole build: pull any of them into the selection and
# `bundled` comes back on for `liters` itself. `cargo tree --workspace
# --no-default-features -e features -i rusqlite` shows `feature "bundled"`
# twice; the two-package selection below shows it zero times. So
# `make test-system-sqlite` is the unbundled run and `--workspace
# --no-default-features` is the bundled one wearing its flag.
#
# Depends on `oracle` for the same reason `test` does, and it matters more
# here: the oracle-gated tests return early and still report `ok`, so a bare
# `cargo test -p liters -p liters-ffi --no-default-features` on a tree with no
# `target/oracle` goes green having silently skipped 25 interop tests -- the
# entire litestream comparison -- with nothing in the output to say so.
test-system-sqlite: oracle
	LITERS_ORACLE_DIR=$(ORACLE_DIR) cargo test -p liters -p liters-ffi --no-default-features

clean-oracle:
	rm -rf $(ORACLE_DIR)

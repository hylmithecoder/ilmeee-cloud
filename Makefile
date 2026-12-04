# ilmeee-cloud. CI (.github/workflows/deploy.yaml) runs `make lint`, `make test`
# and `make build TARGET=x86_64-unknown-linux-musl`.
TARGET ?=
BIN    := ilmeee-cloud
OUT    := build/$(BIN)

ifeq ($(TARGET),)
RELEASE_BIN := target/release/$(BIN)
TARGET_FLAG :=
else
RELEASE_BIN := target/$(TARGET)/release/$(BIN)
TARGET_FLAG := --target $(TARGET)
endif

.PHONY: run test lint build drive-auth clean

# Reads .env if present. Dashboard: http://127.0.0.1:9240/admin
run:
	set -a; [ -f .env ] && . ./.env; set +a; \
	ILMEEE_RT_TOKEN=$${ILMEEE_RT_TOKEN:-dev} RT_DATA_DIR=$${RT_DATA_DIR:-./data} PORT=$${PORT:-9240} cargo run

test:
	cargo test --locked

lint:
	cargo clippy --locked --all-targets -- -D warnings

build:
	cargo build --locked --release $(TARGET_FLAG)
	mkdir -p build
	cp $(RELEASE_BIN) $(OUT)
	@ls -lh $(OUT)

# Prints a Google Drive refresh token (needs GDRIVE_CLIENT_ID / GDRIVE_CLIENT_SECRET).
drive-auth:
	set -a; [ -f .env ] && . ./.env; set +a; cargo run -- drive-auth

clean:
	cargo clean
	$(RM) $(OUT)

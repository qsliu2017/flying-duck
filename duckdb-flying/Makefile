.PHONY: all clean rust-client debug release

BUILD_DIR = build

all: release

rust-client:
	cd client && cargo build --release

debug: rust-client
	mkdir -p $(BUILD_DIR)
	cd $(BUILD_DIR) && cmake -DCMAKE_BUILD_TYPE=Debug .. && cmake --build . --parallel

release: rust-client
	mkdir -p $(BUILD_DIR)
	cd $(BUILD_DIR) && cmake -DCMAKE_BUILD_TYPE=Release .. && cmake --build . --parallel

clean:
	rm -rf $(BUILD_DIR)
	cd client && cargo clean

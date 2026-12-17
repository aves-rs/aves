.PHONY: fmt check lint test test_ci

fmt:
	direnv exec . cargo fmt

check:
	direnv exec . cargo check

lint:
	direnv exec . cargo clippy -- --deny warnings

test:
	direnv exec . cargo test

test_ci:
	direnv exec . cargo test --no-default-features

zedy:
	$(MAKE) fmt
	$(MAKE) check
	$(MAKE) lint
	$(MAKE) test

.PHONY: prep_release release publish_release
prep_release:
	direnv exec . bash scripts/release.sh prep_release

release:
	direnv exec . bash scripts/release.sh release

publish_release:
	direnv exec . bash scripts/publish.sh

.PHONY: clean
clean:
	direnv exec . cargo clean --profile=dev

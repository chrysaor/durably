STEPS ?=
CHECK_STEPS := fmt clippy test doctest doc deny english actionlint gitleaks msrv

.DEFAULT_GOAL := help
.PHONY: help verify $(CHECK_STEPS)

help:
	@echo "make verify [STEPS=...]   run the checks in order: $$(sed -n 's/^ALL_STEPS=(\(.*\))/\1/p' scripts/verify.sh)"
	@echo "make fmt                  cargo fmt check"
	@echo "make clippy               clippy on every target with all features, then the library with each feature alone"
	@echo "make test                 every test with all features, PostgreSQL through testcontainers"
	@echo "make doctest              the documentation tests"
	@echo "make doc                  cargo doc with warnings as errors"
	@echo "make deny                 cargo-deny: advisories, bans, licenses and sources"
	@echo "make english              no non-ASCII character in a tracked text file"
	@echo "make actionlint           lint the GitHub workflows"
	@echo "make gitleaks             scan the whole git history for secrets"
	@echo "make msrv                 cargo check with the rust-version of Cargo.toml"

verify:
	scripts/verify.sh $(STEPS)

$(CHECK_STEPS):
	scripts/verify.sh $@

# Package the native executable and the files needed to follow the README.
.PHONY: dist
dist:
	cargo build --locked --release --target-dir target -p lwwo
	@set -eu; \
	host=$$(rustc -vV | sed -n 's/^host: //p'); \
	version=$$(target/release/lwwo --version | cut -d' ' -f2); \
	bundle="lwwo-$$version-$$host"; \
	mkdir -p target/dist; \
	stage=$$(mktemp -d target/dist/stage.XXXXXXXX); \
	trap 'rm -rf "$$stage"' EXIT; \
	root="$$stage/$$bundle"; \
	mkdir -p "$$root/bin" "$$root/docs/images" "$$root/examples/dags"; \
	cp target/release/lwwo "$$root/bin/"; \
	cp README.md LICENSE "$$root/"; \
	cp docs/configuration.md docs/database.md docs/decisions.md docs/design.md docs/operations.md docs/status.md "$$root/docs/"; \
	cp docs/images/lwwo.png docs/images/tui.png docs/images/run-events.svg "$$root/docs/images/"; \
	cp examples/master.toml examples/worker.toml examples/sales.csv "$$root/examples/"; \
	cp examples/dags/etl_sales.yaml examples/dags/sales_report.yaml "$$root/examples/dags/"; \
	"$$root/bin/lwwo" check "$$root"/examples/dags/*.yaml; \
	COPYFILE_DISABLE=1 tar -czf "$$stage/$$bundle.tar.gz" -C "$$stage" "$$bundle"; \
	(cd "$$stage" && shasum -a 256 "$$bundle.tar.gz" > "$$bundle.tar.gz.sha256"); \
	mv "$$stage/$$bundle.tar.gz" "$$stage/$$bundle.tar.gz.sha256" target/dist/; \
	echo "Created target/dist/$$bundle.tar.gz and its SHA-256 checksum"

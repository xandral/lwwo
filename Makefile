# Both targets use the native toolchain unless TARGET selects a runnable
# alternative such as x86_64-unknown-linux-musl on x86_64 Linux.
.PHONY: dist test-install test-dist
dist:
	sh packaging/dist.sh "$(TARGET)"

test-install:
	sh packaging/test-install.sh

test-dist: test-install
	sh packaging/dist.sh "$(TARGET)" --test

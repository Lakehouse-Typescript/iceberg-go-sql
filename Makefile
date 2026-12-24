.PHONY: lint lint-errors

lint: lint-errors

lint-errors:
	go run ./internal/errorlint .

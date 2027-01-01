# Release guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

1. Review the changes and update the compatibility guide.
2. Run `go test -count=1 ./...`, `go vet ./...`, `go test -race ./...`, and
   `CGO_ENABLED=0 go test -count=1 ./...`.
3. Run `go test -run '^$' -bench . -benchmem` and compare the results with the
   previous release on the same machine.
4. Run the optional Spark round trip using the instructions in the README.
5. Confirm the module version, then publish the release tag.

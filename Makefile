.PHONY: all fmt vet test race bench verify verify-quick fuzz clean

all: fmt vet test

fmt:
	gofmt -w .

vet:
	go vet ./...

## Full unit + edge/concurrency suite
test:
	go test -count=1 -timeout 10m ./...

## Same suite under the race detector
race:
	go test -race -count=1 -timeout 20m ./...

## Throughput benchmarks on one core with allocation reports
bench:
	go test -run='^$$' -bench=. -benchmem -cpu=1 -count=1 -timeout 20m .

## End-to-end acceptance: every spec edge case + perf/memory/concurrency gates
verify:
	go run ./cmd/cborverify

## Faster acceptance run (smaller volumes)
verify-quick:
	go run ./cmd/cborverify -quick

## Short fuzzing pass over the segmentation invariant
fuzz:
	go test -run='^$$' -fuzz=FuzzParserSegmentationInvariant -fuzztime=60s .

clean:
	rm -f cborverify

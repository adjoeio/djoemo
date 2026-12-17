GOMAXPROCS ?= 2
COUNT ?= 8
TIME ?= 250ms
BENCHSTAT ?= benchstat
OUT ?= results.txt

.PHONY: check bench mapping codec compare

check:
	GOWORK=off go test -mod=readonly -timeout=10m -race -count=1 ./...
	GOWORK=off go vet -mod=readonly ./...

bench:
	@if [ -f "$(OUT)" ] || [ -d "$(OUT)" ]; then printf 'Refusing to overwrite %s; choose another OUT or move the existing file.\n' "$(OUT)" >&2; exit 1; fi
	@if GOWORK=off GOMAXPROCS="$(GOMAXPROCS)" go test -mod=readonly -timeout=10m -run '^$$' -bench '^Benchmark(ArticleGet|AccountGet|ArticlePut|AccountPut|ArticleScan1MiB)$$' -benchmem -count="$(COUNT)" -benchtime="$(TIME)" ./... > "$(OUT)" 2>&1; then :; else status=$$?; cat "$(OUT)"; printf 'Benchmark command failed (exit %s); raw output is retained in %s.\n' "$$status" "$(OUT)" >&2; exit "$$status"; fi
	@if $(BENCHSTAT) -row .name -col '/impl@(v1 v2)' "$(OUT)"; then :; else status=$$?; printf 'benchstat failed (exit %s); raw benchmark output is retained in %s. Check BENCHSTAT or the benchmark output.\n' "$$status" "$(OUT)" >&2; exit "$$status"; fi

mapping:
	@if [ -f "$(OUT)" ] || [ -d "$(OUT)" ]; then printf 'Refusing to overwrite %s; choose another OUT or move the existing file.\n' "$(OUT)" >&2; exit 1; fi
	@if GOWORK=off GOMAXPROCS="$(GOMAXPROCS)" go test -mod=readonly -timeout=10m -run '^$$' -bench '^BenchmarkMapping$$' -benchmem -count="$(COUNT)" -benchtime="$(TIME)" . > "$(OUT)" 2>&1; then :; else status=$$?; cat "$(OUT)"; printf 'Benchmark command failed (exit %s); raw output is retained in %s.\n' "$$status" "$(OUT)" >&2; exit "$$status"; fi
	@if $(BENCHSTAT) -row .fullname -col '/impl@(v1 v2)' "$(OUT)"; then :; else status=$$?; printf 'benchstat failed (exit %s); raw benchmark output is retained in %s. Check BENCHSTAT or the benchmark output.\n' "$$status" "$(OUT)" >&2; exit "$$status"; fi

codec:
	@if [ -f "$(OUT)" ] || [ -d "$(OUT)" ]; then printf 'Refusing to overwrite %s; choose another OUT or move the existing file.\n' "$(OUT)" >&2; exit 1; fi
	@if GOWORK=off GOMAXPROCS="$(GOMAXPROCS)" go test -mod=readonly -timeout=10m -run '^$$' -bench '^BenchmarkCodec$$' -benchmem -count="$(COUNT)" -benchtime="$(TIME)" . > "$(OUT)" 2>&1; then :; else status=$$?; cat "$(OUT)"; printf 'Benchmark command failed (exit %s); raw output is retained in %s.\n' "$$status" "$(OUT)" >&2; exit "$$status"; fi
	@if $(BENCHSTAT) -row .fullname -col '/impl@(djoemo-v2 guregu-v2)' "$(OUT)"; then :; else status=$$?; printf 'benchstat failed (exit %s); raw benchmark output is retained in %s. Check BENCHSTAT or the benchmark output.\n' "$$status" >&2; exit "$$status"; fi

compare:
	@if [ -z "$(OLD)" ] || [ -z "$(NEW)" ]; then printf 'Usage: make compare OLD=before.txt NEW=after.txt\n' >&2; exit 2; fi
	@if [ "$(OLD)" = "$(NEW)" ]; then printf 'OLD and NEW must name different benchmark result files.\n' >&2; exit 2; fi
	@if [ ! -f "$(OLD)" ]; then printf 'OLD result file not found or not a regular file: %s\n' "$(OLD)" >&2; exit 2; fi
	@if [ ! -f "$(NEW)" ]; then printf 'NEW result file not found or not a regular file: %s\n' "$(NEW)" >&2; exit 2; fi
	@if $(BENCHSTAT) -filter '/impl:v2' "$(OLD)" "$(NEW)"; then :; else status=$$?; printf 'benchstat failed (exit %s); check BENCHSTAT and that OLD and NEW contain Go benchmark output.\n' "$$status" >&2; exit "$$status"; fi

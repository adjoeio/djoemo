# Benchmarks

This module compares djoemo v2 with v1 and with guregu/dynamo/v2. It is a separate Go
module, so none of these dependencies reach djoemo itself. It builds the local checkout
through `replace github.com/adjoeio/djoemo/v2 => ..`.

The v1 side pins `github.com/adjoeio/djoemo v0.3.0`, `github.com/guregu/dynamo v1.2.1`
and `github.com/aws/aws-sdk-go v1.55.6`. Keep these on the versions you run in
production, otherwise the comparison measures a v1 nobody uses.

The fixtures in `model/` are synthetic. `Article` is a large item of about 21 KB with
nested maps, lists and a set. `Account` is a small one with binary attributes and
optional pointer fields. Nothing needs AWS, DynamoDB, Docker or a network.

## Benchmarks

| Benchmark | Compares | What it measures |
|---|---|---|
| `BenchmarkArticleGet`, `BenchmarkAccountGet` | `impl=v1`, `impl=v2` | a full `GetItem` through each repository and SDK |
| `BenchmarkArticlePut`, `BenchmarkAccountPut` | `impl=v1`, `impl=v2` | a full `PutItem` |
| `BenchmarkArticleScan1MiB` | `impl=v1`, `impl=v2` | one scan response of about 1 MiB, 49 items |
| `BenchmarkMapping` | `impl=v1`, `impl=v2` | encoding and decoding only: guregu v1 `MarshalItem`/`UnmarshalItem` against the v2 codec |
| `BenchmarkCodec` | `impl=djoemo-v2`, `impl=guregu-v2` | the v2 codec against guregu/dynamo/v2 |

The repository benchmarks run the real SDK clients against an in-process HTTP transport
that returns fixed DynamoDB responses, so requests are serialized and signed as usual.
The v2 side uses `djoemo.NewRepository(client)` with the default codec.

`BenchmarkCodec` also runs `ArticleValueMethods` and `ArticlePointerMethods`. Each adds
eight fields to `Article` that encode themselves: four timestamps and four enums. The
first uses value-receiver methods, the second pointer-receiver methods.

Before timing anything, the tests check that both sides write the same attributes and
decode each other's items into the original model (`TestParity`, `TestMappingParity`,
`TestCodecParityWithGureguV2`). Map keys and set members may differ in order.

## Running

From this directory:

```sh
go install golang.org/x/perf/cmd/benchstat@v0.0.0-20260813145340-fd4a688df892
make check                               # race tests and vet
make bench   OUT=/tmp/djoemo-bench.txt   # repository benchmarks
make mapping OUT=/tmp/djoemo-mapping.txt
make codec   OUT=/tmp/djoemo-codec.txt
```

Each target prints a benchstat table and refuses to overwrite an existing `OUT`. Make
variables: `GOMAXPROCS` (default 2), `COUNT` (8 samples), `TIME` (250ms per sample),
`BENCHSTAT` and `OUT`.

To check that the benchmarks run at all, without meaningful numbers:

```sh
GOWORK=off go test -run '^$' -bench . -benchtime=20ms -count=1 ./...
```

To compare two v2 revisions, run `make bench` in both checkouts on the same machine and
settings, then:

```sh
make compare OLD=/tmp/djoemo-bench-old.txt NEW=/tmp/djoemo-bench-new.txt
```

The numbers describe this synthetic workload, not production latency. Don't commit
results from a single run.

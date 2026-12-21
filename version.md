# hands — version

hands reports its own build version through `version.String()` in `internal/version` and the `hands version` verb.

## Precedence

`version.String()` never returns an empty string — it resolves in three tiers:

1. The ldflags-stamped value (`github.com/daedalus-garage/hands/internal/version.ldflagsVersion`), when set — stray whitespace trimmed.
2. The module version from the build info (`runtime/debug.ReadBuildInfo`), when the binary was built from a tagged module — anything non-empty other than `(devel)` (the placeholder `go build` and `go run` carry).
3. `(devel)` — untagged local builds always report something.

## Build stamping

```sh
go build -ldflags "-X github.com/daedalus-garage/hands/internal/version.ldflagsVersion=$(git describe --tags --abbrev=0)" ./cmd/hands
```

With zero tags `git describe --tags --abbrev=0` prints nothing, the stamp is empty, and the fallbacks above carry the report — a pre-first-release tree says `(devel)`.

## Where it shows

- `hands version` prints `version.String()` to stdout and exits 0.
- Nothing else reads it yet: no serve startup banner, no sessions column, no metrics surface.

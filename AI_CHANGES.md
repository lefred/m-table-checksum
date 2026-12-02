# AI-assisted changes

## 2026-12-01 — Opus 5.5 (model ID claude-opus-5-5)

Generate the docs

## 2026-12-02 — Opus 5.5 (model ID claude-opus-5-5)

Build and release workflow
- `.github/workflows/release.yml`: gofmt, go vet and go test -race, then
  static binaries for linux, darwin (amd64, arm64) and windows (amd64) on every
  push and pull request; a `v*` tag publishes a GitHub release with the
  archives and `SHA256SUMS`
- `cmd/m-table-checksum/main.go`: `--version` flag, set at build time from the
  tag (`-X main.version=...`, default `dev`)
- `README.md`: Installation section (releases, building with Go, making a
  release by pushing a tag)

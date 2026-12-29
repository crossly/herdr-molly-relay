# herdr-molly-relay Project Rules

## Versioning (CalVer — https://calver.org/)
Synchronized with **Molly Herdr** (`molly-herdr`) release conventions:
- Every release/iteration MUST follow **CalVer**:
  - `RelayVersion`: `YYYY.0M.0D.MICRO` (e.g. `2026.12.29.1` → `2026.12.29.2` → `2026.12.30.1`)
  - Git Tag / GitHub Release: `vYYYY.0M.0D.MICRO` (e.g. `v2026.12.29.1`)
  - Protocol wire version (`RelayProtocol`): integer incremented only on breaking WS frame changes (currently `1`).
- Always run `node scripts/bump_calver.mjs` before packaging or tagging a new release so `internal/protocol/protocol.go` stays in sync.
- Release archives follow `herdr-molly-relay-<os>-<arch>.tar.gz` (`darwin-arm64`, `darwin-amd64`, `linux-amd64`, `linux-arm64`) accompanied by `SHA256SUMS.txt` so `releases/latest/download/...` stays stable for 1-tap installers.

## Verification Gates
- `go vet ./...`
- `go test -race -count=1 ./...`
- `bash scripts/release.sh`

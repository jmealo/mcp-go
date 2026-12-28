This repo is Gisual's fork of github.com/mark3labs/mcp-go, used by gisual-mcp. AGENTS.md has upstream's code conventions.

- Keep our difference from upstream small. Do not ask for style changes or refactors in upstream code.
- An MR from `sync-review/<name>` into `sync-review/<name>-base` shows only what people changed in an upstream merge, and is never merged. Its base has conflict markers on purpose. Check that each resolution keeps both sides' behaviour.
- Tasks saved in a `TaskStore` must survive a server shutdown, so that the next server can resume them.
- `client/transport` builds a helper program from an empty cache in many tests, so on a busy review host it passes Go's own limit of 10 minutes. Test it with `go test -timeout 20m ./client/transport`. A `test timed out after 10m0s` there is not a finding.

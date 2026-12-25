# Health Scheduler (`health-scheduler`)

Confidence-damped health and relative median TTFB scheduler plugin with sliding window stats and management stats route.

Built on CLIProxyAPI Plugin ABI v2 (`cliproxy_plugin_init_v2`, schema v16).

## Build

```bash
CGO_ENABLED=1 go build -trimpath -buildmode=c-shared -o dist/health-scheduler.$(go env GOOS | sed 's/darwin/dylib/;s/linux/so/;s/windows/dll/') .
```

## Test

```bash
go test -race ./...
go vet ./...
```

## License

MIT

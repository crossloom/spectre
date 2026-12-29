<div align="center">

<img src="asset/logo.svg" alt="spectre logo" width="125">

<a href="https://count.owenewans.org/crossloom/spectre?plain&notitle"><img src="https://count.owenewans.org/crossloom/spectre?plain&notitle" alt="repository stats"></a>

</div>

## what

browser network stacks as a go library for the clients of [crossloom](https://github.com/crossloom/crossloom) transports. streams are opened over one tls connection by the network code of the browser, on linux, windows and macos, without cgo. details in [man](man)

```go
lib, err := cronet.Fetch(ctx, "")
if err != nil {
	return err
}
client, err := cronet.New(spectre.Config{
	Library:      lib,
	URL:          "https://example.com/api/stream",
	Dial:         new(net.Dialer).DialContext,
	UserAgent:    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Safari/537.36",
	StreamWindow: 6 << 20,
	ConnWindow:   15 << 20,
})
if err != nil {
	return err
}
defer client.Close()
stream, err := client.Open(ctx, http.Header{"Content-Type": {"application/octet-stream"}})
if err != nil {
	return err
}
defer stream.Close()
go io.Copy(stream, os.Stdin)
_, err = io.Copy(os.Stdout, stream)
```

## road

- [x] cronet, the network stack of chromium
- [ ] necko, the one of firefox
- [ ] the one of safari

## license

[the unlicense](license), [third party](third-party)

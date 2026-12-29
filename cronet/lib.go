package cronet

import (
	"context"
	_ "embed"
	"fmt"
	"path/filepath"
	"sync"
	"unsafe"

	"github.com/crossloom/spectre/internal/library"
	"github.com/ebitengine/purego"
)

//go:embed library.json
var pinJSON []byte

var pin = library.Parse(pinJSON)

// Version is the version of chromium that Fetch downloads
func Version() string { return pin.Version }

// Fetch returns the path of the library for Config.Library. the first call
// downloads it into dir and checks it against the sha256 in this package. an
// empty dir is /var/cache/spectre for root and the user cache directory for
// others
func Fetch(ctx context.Context, dir string) (string, error) {
	file, err := pin.Fetch(ctx, dir)
	if err != nil {
		return "", fmt.Errorf("cronet: %w", err)
	}
	return file, nil
}

// the c functions, from cronet_c.h, cronet.idl_c.h and bidirectional_stream_c.h
type lib struct {
	engineCreate   func() uintptr
	engineDestroy  func(engine uintptr)
	engineStart    func(engine, params uintptr) int32
	engineShutdown func(engine uintptr) int32
	engineCloseAll func(engine uintptr)
	engineDialer   func(engine, dial, context uintptr)
	engineVerifier func(engine, verifier uintptr)
	engineStreams  func(engine uintptr) uintptr
	engineVersion  func(engine uintptr) string
	verifier       func(pem string) uintptr

	paramsCreate  func() uintptr
	paramsDestroy func(params uintptr)
	paramsCheck   func(params uintptr, on bool)
	paramsQUIC    func(params uintptr, on bool)
	paramsHTTP2   func(params uintptr, on bool)
	paramsAgent   func(params uintptr, agent string)
	paramsOptions func(params uintptr, json string)

	streamCreate  func(engine, annotation uintptr, callbacks unsafe.Pointer) uintptr
	streamDestroy func(stream uintptr) int32
	streamStart   func(stream uintptr, url string, priority int32, method string, header *headerArray, end bool) int32
	streamRead    func(stream uintptr, buf *byte, size int32) int32
	streamWrite   func(stream uintptr, buf *byte, size int32, end bool) int32
	streamCancel  func(stream uintptr)

	dial uintptr // connect as a c function
	// struct bidirectional_stream_callback. the library keeps a pointer to it
	callbacks [8]uintptr
}

var (
	loading sync.Mutex
	loaded  *lib
	file    string
)

// a process has one copy of the library and never unloads it
func load(path string) (*lib, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	loading.Lock()
	defer loading.Unlock()
	if loaded != nil {
		if path != file {
			return nil, fmt.Errorf("%s is loaded already, it cannot be replaced by %s", file, path)
		}
		return loaded, nil
	}
	handle, err := open(path)
	if err != nil {
		return nil, err
	}
	l := &lib{}
	for name, f := range map[string]any{
		"Cronet_Engine_Create":                         &l.engineCreate,
		"Cronet_Engine_Destroy":                        &l.engineDestroy,
		"Cronet_Engine_StartWithParams":                &l.engineStart,
		"Cronet_Engine_Shutdown":                       &l.engineShutdown,
		"Cronet_Engine_CloseAllConnections":            &l.engineCloseAll,
		"Cronet_Engine_SetDialer":                      &l.engineDialer,
		"Cronet_Engine_SetMockCertVerifierForTesting":  &l.engineVerifier,
		"Cronet_Engine_GetStreamEngine":                &l.engineStreams,
		"Cronet_Engine_GetVersionString":               &l.engineVersion,
		"Cronet_CreateCertVerifierWithRootCerts":       &l.verifier,
		"Cronet_EngineParams_Create":                   &l.paramsCreate,
		"Cronet_EngineParams_Destroy":                  &l.paramsDestroy,
		"Cronet_EngineParams_enable_check_result_set":  &l.paramsCheck,
		"Cronet_EngineParams_enable_quic_set":          &l.paramsQUIC,
		"Cronet_EngineParams_enable_http2_set":         &l.paramsHTTP2,
		"Cronet_EngineParams_user_agent_set":           &l.paramsAgent,
		"Cronet_EngineParams_experimental_options_set": &l.paramsOptions,
		"bidirectional_stream_create":                  &l.streamCreate,
		"bidirectional_stream_destroy":                 &l.streamDestroy,
		"bidirectional_stream_start":                   &l.streamStart,
		"bidirectional_stream_read":                    &l.streamRead,
		"bidirectional_stream_write":                   &l.streamWrite,
		"bidirectional_stream_cancel":                  &l.streamCancel,
	} {
		addr, err := symbol(handle, name)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		purego.RegisterFunc(f, addr)
	}
	l.dial = purego.NewCallback(connect)
	l.callbacks = [8]uintptr{
		purego.NewCallback(onReady),
		purego.NewCallback(onHeaders),
		purego.NewCallback(onRead),
		purego.NewCallback(onWritten),
		purego.NewCallback(onTrailers),
		purego.NewCallback(onSucceeded),
		purego.NewCallback(onFailed),
		purego.NewCallback(onCanceled),
	}
	loaded, file = l, path
	return l, nil
}

type header struct{ key, value *byte }

type headerArray struct {
	count, capacity uintptr
	headers         *header
}

func cString(s string) *byte { return &append([]byte(s), 0)[0] }

func goString(p *byte) string {
	n := 0
	for *(*byte)(unsafe.Add(unsafe.Pointer(p), n)) != 0 {
		n++
	}
	return string(unsafe.Slice(p, n))
}

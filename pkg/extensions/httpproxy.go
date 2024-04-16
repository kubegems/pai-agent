package extensions

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"sync"

	"golang.org/x/sync/errgroup"
	"xiaoshiai.cn/edge/pkg/tunnel"
)

var _ Extension = (*HTTPProxyExtension)(nil)

type HTTPProxyExtension struct {
	BufferPool *sync.Pool
	Dialer     net.Dialer
}

// HandleRequest implements Extension.
func (h *HTTPProxyExtension) HandleRequest(w http.ResponseWriter, r *http.Request) {
	if r.Method == "CONNECT" {
		h.connect(w, r)
		return
	}
	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

// Name implements Extension.
func (h *HTTPProxyExtension) Name() string {
	return "http-proxy"
}

func (h *HTTPProxyExtension) connect(w http.ResponseWriter, r *http.Request) {
	hij, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "Hijacking not supported", http.StatusBadRequest)
		return
	}
	src, _, err := hij.Hijack()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer src.Close()
	dest, err := h.Dialer.Dial("tcp", r.Host)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	defer dest.Close()
	// https://datatracker.ietf.org/doc/html/rfc9110#name-connect
	w.WriteHeader(http.StatusOK)

	wg := errgroup.Group{}
	wg.Go(func() error {
		_, err := io.Copy(src, dest)
		return err
	})
	wg.Go(func() error {
		_, err := io.Copy(dest, src)
		return err
	})
	if err := wg.Wait(); err != nil {
		return
	}
}

type HTTPProxyRelay struct {
	man       tunnel.Manager
	transport http.RoundTripper
	rp        *httputil.ReverseProxy
}

func NewHTTPProxyRelay(man tunnel.Manager) *HTTPProxyRelay {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			network = tunnel.NetworkTunnel
			return man.Dial(ctx, network, addr)
		},
	}
	return &HTTPProxyRelay{
		man:       man,
		transport: transport,
	}
}

func (p HTTPProxyRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rp := httputil.ReverseProxy{
		Transport: p.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetXForwarded()
		},
	}
	rp.ServeHTTP(w, r)
}

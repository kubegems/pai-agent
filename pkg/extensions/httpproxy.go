package extensions

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/proxy"
	"k8s.io/klog/v2"
)

var _ Extension = (*HTTPProxyExtension)(nil)

type HTTPProxyExtension struct {
	BufferPool *sync.Pool
	Dialer     net.Dialer
}

// HandleRequest implements Extension.
func (h *HTTPProxyExtension) HandleRequest(w http.ResponseWriter, r *http.Request) {
	// if r.Method == "CONNECT" {
	// 	h.connect(w, r)
	// 	return
	// }
	p := strings.TrimPrefix(r.URL.Path, "/proxy")
	pathfragments := strings.Split(strings.TrimPrefix(p, "/"), "/")
	addrstr, leftpath := pathfragments[0], strings.Join(pathfragments[1:], "/")
	svcScheme, svcName, portStr, valid := utilnet.SplitSchemeNamePort(addrstr)
	if !valid {
		http.Error(w, fmt.Sprintf("invalid service request %q", p), http.StatusBadRequest)
	}
	dest := &url.URL{
		Scheme: svcScheme,
		Host: func() string {
			if portStr != "" {
				return net.JoinHostPort(svcName, portStr)
			}
			return svcName
		}(),
		Path: leftpath,
	}
	handler := proxy.NewUpgradeAwareHandler(dest,
		nil, false, false, proxy.NewErrorResponder(&responsder{}))
	handler.UseLocationHost = true
	handler.ServeHTTP(w, r)
}

type responsder struct{}

func (r responsder) Error(err error) {
	klog.Errorf("proxy error: %s", err)
}

// Name implements Extension.
func (h *HTTPProxyExtension) Name() string {
	return "proxy"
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

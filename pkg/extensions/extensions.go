package extensions

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"
	"xiaoshiai.cn/edge/pkg/tunnel"
)

type Extension interface {
	Name() string
	HandleRequest(w http.ResponseWriter, r *http.Request)
}

type ExtensionHost interface {
	Install(ext ...Extension)
	Run(ctx context.Context) error
}

var _ ExtensionHost = (*DefaultExtensionHost)(nil)

type Options struct {
	ReportInterval time.Duration
	OnDiscovery    func(ctx context.Context, from string, dis ReportContent) error
	GetMeta        func() map[string]string
}

type DefaultExtensionHost struct {
	man     tunnel.Manager
	cli     *http.Client
	getmeta func() map[string]string
	options *Options
	svcs    map[string]http.Handler
}

func NewDefaultExtensionHost(man tunnel.Manager, options *Options) *DefaultExtensionHost {
	exthost := &DefaultExtensionHost{
		cli: &http.Client{
			Transport: &http.Transport{
				ResponseHeaderTimeout: 10 * time.Second,
				DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
					network = tunnel.NetworkTunnel
					return man.Dial(ctx, network, addr)
				},
			},
		},
		svcs:    map[string]http.Handler{},
		man:     man,
		options: options,
		getmeta: options.GetMeta,
	}
	if options.OnDiscovery != nil {
		exthost.Install(NewReport(options.OnDiscovery))
	}
	return exthost
}

func (d *DefaultExtensionHost) Install(exts ...Extension) {
	for _, ext := range exts {
		name := ext.Name()
		if _, ok := d.svcs[name]; ok {
			panic(fmt.Errorf("extension %s already installed", name))
		}
		d.svcs[name] = http.HandlerFunc(ext.HandleRequest)
	}
}

func (d *DefaultExtensionHost) Run(ctx context.Context) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return d.listen(ctx)
	})
	if d.options.ReportInterval != 0 {
		slog.Info("report interval", "interval", d.options.ReportInterval)
		eg.Go(func() error {
			return d.runReport(ctx, d.options.ReportInterval)
		})
	}
	return eg.Wait()
}

func (d *DefaultExtensionHost) listen(ctx context.Context) error {
	slog.Info("starting extension host")
	ln, err := d.man.Listen(tunnel.NetworkTunnel, ":80")
	if err != nil {
		return err
	}
	defer ln.Close()
	slog.Info("extension host listening", "addr", ln.Addr().String())

	srv := &http.Server{
		Handler: d.handler(),
		BaseContext: func(l net.Listener) context.Context {
			return ctx
		},
	}
	go func() {
		<-ctx.Done()
		srv.Shutdown(ctx)
	}()
	return srv.Serve(ln)
}

func (d *DefaultExtensionHost) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		path = strings.TrimPrefix(path, "/")
		if handler, ok := d.svcs[path]; ok {
			handler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	})
}

func (s *DefaultExtensionHost) runReport(ctx context.Context, interval time.Duration) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			data := ReportContent{
				Address:    s.man.LocalAddress(),
				Capability: maps.Keys(s.svcs),
			}
			if s.getmeta != nil {
				data.Metadata = s.getmeta()
			}
			for _, iface := range s.man.DefaultInterfaces() {
				if err := JSONPost(s.cli, ctx, iface.Addr(), "report", data); err != nil {
					slog.Error("report", "err", err)
				}
			}
			timer.Reset(interval)
		}
	}
}

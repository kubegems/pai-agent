package extensions

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"strings"
	"time"

	"golang.org/x/exp/maps"
	"golang.org/x/sync/errgroup"
	"k8s.io/klog/v2"
	"xiaoshiai.cn/edge/pkg/tunnel"
)

type Extension interface {
	Name() string
	HandleRequest(w http.ResponseWriter, r *http.Request)
}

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
		cli:     &http.Client{Transport: man.Transport()},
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

func (d *DefaultExtensionHost) Run(ctx context.Context, tlscfg *tls.Config) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		klog.Info("starting extension host")
		return d.man.Serve(ctx, tlscfg, d.handler())
	})
	if d.options.ReportInterval != 0 {
		klog.Info("report interval is set, start reporting")
		eg.Go(func() error {
			return d.runReport(ctx, d.options.ReportInterval)
		})
	}
	return eg.Wait()
}

func (d *DefaultExtensionHost) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		segments := strings.SplitN(strings.TrimPrefix(r.URL.Path, "/"), "/", 2)
		if len(segments) == 0 {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		svc := segments[0]
		if handler, ok := d.svcs[svc]; ok {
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
				Address:    s.man.LocalAddr().String(),
				Capability: maps.Keys(s.svcs),
			}
			if s.getmeta != nil {
				data.Metadata = s.getmeta()
			}
			for _, iface := range s.man.Interfaces(tunnel.WithUpstream()) {
				if err := JSONPost(s.cli, ctx, iface.Addr(), "report", data); err != nil {
					klog.Error("report failed", err)
				}
			}
			timer.Reset(interval)
		}
	}
}

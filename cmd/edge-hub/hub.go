package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
	"k8s.io/klog/v2"
	"xiaoshiai.cn/edge/pkg/extensions"
	"xiaoshiai.cn/edge/pkg/tunnel"
	"xiaoshiai.cn/edge/pkg/tunnel/transport/grpc"
)

func main() {
	if err := NewEdgeHubCmd().Execute(); err != nil {
		fmt.Println(err.Error())
		os.Exit(127)
	}
}

type Options struct {
	Listen         string
	Debug          bool
	ID             string
	ReportInterval time.Duration
	Token          string
	TLS            *tunnel.TLSOptions
	Upstream       *UpstreamOptions
}

type UpstreamOptions struct {
	Addr string
	TLS  *tunnel.TLSOptions
}

func NewDefaultOptions() *Options {
	return &Options{
		Listen:         ":5000",
		ID:             "edge-hub",
		ReportInterval: time.Second * 10,
		TLS:            &tunnel.TLSOptions{},
		Upstream: &UpstreamOptions{
			Addr: "127.0.0.1:5001",
			TLS:  &tunnel.TLSOptions{},
		},
	}
}

func NewEdgeHubCmd() *cobra.Command {
	options := NewDefaultOptions()
	cmd := &cobra.Command{
		Use: "hub",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			return Run(ctx, options)
		},
	}

	fs := cmd.Flags()
	fs.StringVar(&options.Listen, "listen", options.Listen, "listen address")
	fs.StringVar(&options.ID, "id", options.ID, "device id")
	fs.StringVar(&options.Token, "token", options.Token, "device token")
	fs.DurationVar(&options.ReportInterval, "report-interval", options.ReportInterval, "report interval")
	fs.StringVar(&options.TLS.CertFile, "tls-cert", options.TLS.CertFile, "tls cert file")
	fs.StringVar(&options.TLS.KeyFile, "tls-key", options.TLS.KeyFile, "tls key file")
	fs.BoolVar(&options.TLS.InsecureSkipVerify, "tls-insecure", options.TLS.InsecureSkipVerify, "tls insecure skip verify")
	fs.BoolVar(&options.Debug, "debug", options.Debug, "debug mode")
	return cmd
}

func Run(ctx context.Context, options *Options) error {
	devauthn := &AskUpstreamAuthenticator{}
	man, err := tunnel.NewManager(options.ID, &tunnel.Options{Authenticator: devauthn})
	if err != nil {
		return err
	}
	devauthn.man = man

	transport := grpc.NewTransport()
	ext := extensions.NewDefaultExtensionHost(man, &extensions.Options{
		ReportInterval: options.ReportInterval,
		GetMeta: func() map[string]string {
			return map[string]string{
				"id":       options.ID,
				"listen":   options.Listen,
				"upstream": options.Upstream.Addr,
			}
		},

		OnDiscovery: func(ctx context.Context, from string, data extensions.ReportContent) error {
			return forwardReport(ctx, man, data)
		},
	})

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		tlsConfig := &tls.Config{
			Certificates:       []tls.Certificate{},
			InsecureSkipVerify: true,
		}
		return transport.Listen(ctx, options.Listen, tlsConfig, func(d tunnel.Device) {
			if err := man.Connect(ctx, d, tunnel.ConnectOptions{}); err != nil {
				klog.Errorf("accept device error: %v", err)
			}
		})
	})
	eg.Go(func() error {
		tlsConfig := &tls.Config{
			Certificates:       []tls.Certificate{},
			InsecureSkipVerify: true,
		}
		return tunnel.Retry(ctx, func(ctx context.Context) error {
			klog.Infof("connecting upstream %s", options.Upstream.Addr)
			dev, err := transport.Open(ctx, options.Upstream.Addr, tlsConfig)
			if err != nil {
				klog.Errorf("open upstream error: %v", err)
				return err
			}
			if err := man.Connect(ctx, dev, tunnel.ConnectOptions{IsUpstream: true, Token: options.Token}); err != nil {
				klog.Errorf("connect upstream error: %v", err)
				return err
			}
			return nil
		})
	})
	eg.Go(func() error {
		return ext.Run(ctx)
	})
	return eg.Wait()
}

func forwardReport(ctx context.Context, man tunnel.Manager, data extensions.ReportContent) error {
	cli := &http.Client{Transport: &http.Transport{DialContext: man.Dial}}
	for _, iface := range man.DefaultInterfaces() {
		extensions.JSONPost(cli, ctx, iface.Addr(), "report", data)
	}
	return nil
}

type AskUpstreamAuthenticator struct {
	man tunnel.Manager
	cli *http.Client
}

func (a *AskUpstreamAuthenticator) Authentication(ctx context.Context, id, challenge, value string, options tunnel.ConnectOptions) error {
	if options.IsUpstream {
		return nil
	}
	ifaces := a.man.Interfaces()
	if len(ifaces) == 0 {
		return nil
	}
	iface := ifaces[0]
	if a.cli == nil {
		a.cli = &http.Client{Transport: &http.Transport{DialContext: a.man.Dial}}
	}
	data := &extensions.AuthenticationContent{
		Identifier: id,
		Challenge:  challenge,
		Value:      value,
		Options:    tunnel.ConnectOptions{},
	}
	return extensions.JSONPost(a.cli, ctx, iface.Addr(), "auth", data)
}

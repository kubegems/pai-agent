package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
	"xiaoshiai.cn/edge/pkg/extensions"
	"xiaoshiai.cn/edge/pkg/tunnel"
	"xiaoshiai.cn/edge/pkg/tunnel/transport/grpc"
)

func main() {
	if err := NewEdgeAgentCmd().Execute(); err != nil {
		fmt.Println(err.Error())
		os.Exit(127)
	}
}

func NewEdgeAgentCmd() *cobra.Command {
	options := NewDefaultOptions()
	cmd := &cobra.Command{
		Use: "agent",
		Example: `
	Or set kubegems-edge device id from flag:
	$ edge-agent --deviceid=sn-123456
		`,

		RunE: func(cmd *cobra.Command, args []string) error {
			if b, _ := cmd.Flags().GetBool("help"); b {
				return cmd.Help()
			}
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			if options.Debug {
				slog.SetLogLoggerLevel(slog.LevelDebug)
			}
			return Run(ctx, options)
		},
	}
	fs := cmd.Flags()
	fs.StringVar(&options.ID, "device-id", options.ID, "device id")
	fs.StringVar(&options.Token, "token", options.Token, "device token")
	fs.StringVar(&options.Upstream, "upstream", options.Upstream, "upstream address")
	fs.StringVar(&options.TLS.CertFile, "tls-cert", options.TLS.CertFile, "tls cert file")
	fs.StringVar(&options.TLS.KeyFile, "tls-key", options.TLS.KeyFile, "tls key file")
	fs.BoolVar(&options.TLS.InsecureSkipVerify, "tls-insecure", options.TLS.InsecureSkipVerify, "tls insecure skip verify")
	fs.DurationVar(&options.ReportInterval, "report-interval", options.ReportInterval, "report interval")
	fs.BoolVar(&options.Debug, "debug", options.Debug, "debug mode")
	return cmd
}

type Options struct {
	Debug          bool
	ID             string // agent id
	ReportInterval time.Duration
	Token          string // token to authenticate
	Upstream       string
	TLS            *tunnel.TLSOptions
}

func NewDefaultOptions() *Options {
	return &Options{
		ID:             "",
		Token:          "",
		ReportInterval: 10 * time.Second,
		Upstream:       "",
		TLS:            nil,
	}
}

func Run(ctx context.Context, options *Options) error {
	transport := grpc.NewTransport()
	manager, err := tunnel.NewManager(options.ID, &tunnel.Options{})
	if err != nil {
		return err
	}
	extensions := extensions.NewDefaultExtensionHost(manager, &extensions.Options{ReportInterval: options.ReportInterval})

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return tunnel.Retry(ctx, func(ctx context.Context) error {
			addr, id := options.Upstream, options.ID
			slog.Info("connecting upstream", "addr", addr, "local", id)
			dev, err := transport.Open(ctx, addr, options.TLS.ToTLSConfig())
			if err != nil {
				return err
			}
			return manager.Connect(ctx, dev, tunnel.ConnectOptions{IsUpstream: true, Token: options.Token})
		})
	})
	eg.Go(func() error {
		return extensions.Run(ctx)
	})
	return eg.Wait()
}

package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"golang.org/x/sync/errgroup"
	certutil "k8s.io/client-go/util/cert"
	cliflag "k8s.io/component-base/cli/flag"
	logsv1 "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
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
			verflag.PrintAndExitIfRequested()
			if err := logsv1.ValidateAndApply(options.Logs, nil); err != nil {
				return err
			}
			cliflag.PrintFlags(cmd.Flags())
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			return Run(ctx, options)
		},
	}
	fs := cmd.Flags()
	verflag.AddFlags(fs)
	options.AddFlags(fs)
	return cmd
}

type Options struct {
	ID             string // agent id
	ReportInterval time.Duration
	Token          string // token to authenticate
	Upstream       string
	Logs           *logsv1.LoggingConfiguration
}

func (o *Options) AddFlags(fs *pflag.FlagSet) {
	fs.DurationVar(&o.ReportInterval, "report-interval", 10*time.Second, "report interval")
	fs.StringVar(&o.ID, "id", o.ID, "edge device id")
	fs.StringVar(&o.Token, "token", o.Token, "edge device token")
	fs.StringVar(&o.Upstream, "upstream", o.Upstream, "upstream address")
	logsv1.AddFlags(o.Logs, fs)
}

func NewDefaultOptions() *Options {
	return &Options{
		ID:             "",
		Token:          "",
		ReportInterval: 10 * time.Second,
		Upstream:       "",
		Logs:           logsv1.NewLoggingConfiguration(),
	}
}

func Run(ctx context.Context, options *Options) error {
	if options.Upstream == "" {
		return fmt.Errorf("upstream is required")
	}
	cert, key, err := certutil.GenerateSelfSignedCertKey(options.ID, nil, nil)
	if err != nil {
		return err
	}
	certificate, err := tls.X509KeyPair(cert, key)
	if err != nil {
		return err
	}

	tlsConfig := &tls.Config{Certificates: []tls.Certificate{certificate}}

	manager, err := tunnel.NewManager(ctx, options.ID, &tunnel.Options{})
	if err != nil {
		return err
	}
	ext := extensions.NewDefaultExtensionHost(manager, &extensions.Options{ReportInterval: options.ReportInterval})

	ext.Install(
		&extensions.HTTPProxyExtension{},
		extensions.NewSteamingService(),
	)

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		clientTlsConfig := &tls.Config{InsecureSkipVerify: true}
		return tunnel.Retry(ctx, func(ctx context.Context) error {
			klog.Infof("connecting upstream: %s", options.Upstream)
			dev, err := grpc.Open(ctx, options.Upstream, clientTlsConfig)
			if err != nil {
				klog.Errorf("failed to connect upstream: %s", err)
				return err
			}
			if err := manager.Connect(ctx, dev, tunnel.ConnectOptions{IsUpstream: true, Token: options.Token}); err != nil {
				klog.Errorf("failed to connect upstream: %s", err)
				return err
			}
			return nil
		})
	})
	eg.Go(func() error {
		return ext.Run(ctx, tlsConfig)
	})
	return eg.Wait()
}

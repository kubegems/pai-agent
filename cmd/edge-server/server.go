package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"
	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2/textlogger"
	ctrl "sigs.k8s.io/controller-runtime"
	edgev1 "xiaoshiai.cn/edge/apis/edge.xiaoshiai.cn/v1"
	"xiaoshiai.cn/edge/pkg/apiserver"
	"xiaoshiai.cn/edge/pkg/controller"
	"xiaoshiai.cn/edge/pkg/extensions"
	"xiaoshiai.cn/edge/pkg/tunnel"
	"xiaoshiai.cn/edge/pkg/tunnel/transport/grpc"
)

func GetScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	edgev1.AddToScheme(scheme)
	return scheme
}

func main() {
	if err := NewServerCmd().Execute(); err != nil {
		fmt.Println(err.Error())
		os.Exit(127)
	}
}

func NewServerCmd() *cobra.Command {
	options := NewDefaultOptions()
	cmd := &cobra.Command{
		Use: "hub",
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()
			if options.Debug {
				slog.SetLogLoggerLevel(slog.LevelDebug)
				ctrl.SetLogger(textlogger.NewLogger(textlogger.NewConfig(
					textlogger.Verbosity(5),
				)))
			}
			return Run(ctx, options)
		},
	}
	fs := cmd.Flags()
	fs.StringVar(&options.Listen, "listen", options.Listen, "listen address")
	fs.StringVar(&options.ID, "id", options.ID, "id of this edge-hub")
	fs.StringVar(&options.TLS.CertFile, "tls-cert", options.TLS.CertFile, "tls cert file")
	fs.StringVar(&options.TLS.KeyFile, "tls-key", options.TLS.KeyFile, "tls key file")
	fs.BoolVar(&options.Debug, "debug", options.Debug, "debug mode")
	return cmd
}

type Options struct {
	Listen string
	Debug  bool
	ID     string
	TLS    *tunnel.TLSOptions
}

func NewDefaultOptions() *Options {
	return &Options{
		Listen: ":5001",
		ID:     "edge-server",
		TLS:    &tunnel.TLSOptions{},
	}
}

func Run(ctx context.Context, options *Options) error {
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("failed to get config: %w", err)
	}
	ctrloptions := ctrl.Options{
		Scheme:                  GetScheme(),
		LeaderElection:          true,
		LeaderElectionID:        "edge-server",
		LeaderElectionNamespace: "default",
	}
	mgr, err := ctrl.NewManager(cfg, ctrloptions)
	if err != nil {
		return fmt.Errorf("failed to create manager: %w", err)
	}
	devc := controller.NewDeviceController(mgr.GetClient(), &controller.Options{})

	devauthn := tunnel.AuthenticatorFunc(devc.OnAuthDevice)
	tunoptions := &tunnel.Options{
		Authenticator: devauthn,
		Eventer:       tunnel.EventerFunc(devc.OnTunnelEvent),
	}
	man, err := tunnel.NewManager(options.ID, tunoptions)
	if err != nil {
		return err
	}
	ext := extensions.NewDefaultExtensionHost(man, &extensions.Options{
		OnDiscovery: devc.OnRecvReport,
	})

	ext.Install(extensions.NewAuthExtension(devauthn))
	transport := grpc.NewTransport()

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return transport.Listen(ctx, options.Listen, options.TLS.ToTLSConfig(), func(d tunnel.Device) {
			if err := man.Connect(ctx, d, tunnel.ConnectOptions{}); err != nil {
				slog.Info("accept", "err", err)
			}
		})
	})
	eg.Go(func() error {
		return ext.Run(ctx)
	})
	eg.Go(func() error {
		return devc.Run(ctx)
	})
	eg.Go(func() error {
		return mgr.Start(ctx)
	})
	eg.Go(func() error {
		return apiserver.Run(ctx, &apiserver.Options{})
	})
	return eg.Wait()
}

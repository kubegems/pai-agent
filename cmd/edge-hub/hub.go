package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"golang.org/x/sync/errgroup"
	utilerrors "k8s.io/apimachinery/pkg/util/errors"
	genericapiserver "k8s.io/apiserver/pkg/server"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/component-base/logs"
	logsv1 "k8s.io/component-base/logs/api/v1"
	"k8s.io/component-base/version/verflag"
	"k8s.io/klog/v2"
	"xiaoshiai.cn/edge/pkg/apiserver"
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
	SecureServing  *genericoptions.SecureServingOptions
	Logs           *logs.Options
	ID             string
	ReportInterval time.Duration
	Token          string
	Upstream       *UpstreamOptions
}

func (o *Options) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.ID, "id", o.ID, "edge device id")
	fs.DurationVar(&o.ReportInterval, "report-interval", o.ReportInterval, "report interval")
	fs.StringVar(&o.Token, "token", o.Token, "edge device token")
	fs.StringVar(&o.Upstream.Addr, "upstream", o.Upstream.Addr, "upstream address")
	logsv1.AddFlags(o.Logs, fs)
	o.SecureServing.AddFlags(fs)
}

func (o *Options) Validate() []error {
	errs := []error{}
	errs = append(errs, o.SecureServing.Validate()...)
	return errs
}

type UpstreamOptions struct {
	Addr string
}

func NewDefaultOptions() *Options {
	secureServing := genericoptions.NewSecureServingOptions()
	secureServing.BindPort = 5000
	secureServing.ServerCert.CertDirectory = "certs"

	return &Options{
		SecureServing:  secureServing,
		ID:             "edge-hub",
		Logs:           logs.NewOptions(),
		ReportInterval: time.Second * 10,
		Upstream: &UpstreamOptions{
			Addr: "127.0.0.1:5001",
		},
	}
}

func NewEdgeHubCmd() *cobra.Command {
	options := NewDefaultOptions()
	cmd := &cobra.Command{
		Use: "hub",
		RunE: func(cmd *cobra.Command, args []string) error {
			verflag.PrintAndExitIfRequested()
			// Activate logging as soon as possible, after that
			// show flags with the final logging configuration.
			if err := logsv1.ValidateAndApply(options.Logs, nil); err != nil {
				return err
			}
			cliflag.PrintFlags(cmd.Flags())
			if errs := options.Validate(); len(errs) != 0 {
				return utilerrors.NewAggregate(errs)
			}
			ctx := genericapiserver.SetupSignalContext()
			return Run(ctx, options)
		},
	}
	fs := cmd.Flags()
	verflag.AddFlags(fs)
	options.AddFlags(fs)
	return cmd
}

func Run(ctx context.Context, options *Options) error {
	if err := options.SecureServing.MaybeDefaultWithSelfSignedCerts("localhost", nil, []net.IP{net.ParseIP("127.0.0.1")}); err != nil {
		return err
	}
	var secureServingInfo *genericapiserver.SecureServingInfo
	if err := options.SecureServing.ApplyTo(&secureServingInfo); err != nil {
		return err
	}

	tlsConfig, err := apiserver.TlsConfigFrom(ctx, secureServingInfo)
	if err != nil {
		return err
	}

	man, err := tunnel.NewManager(ctx, options.ID, &tunnel.Options{})
	if err != nil {
		return err
	}
	man.Authn = &AskUpstreamAuthenticator{man: man}

	onAccept := func(d tunnel.Device) {
		if err := man.Connect(ctx, d, tunnel.ConnectOptions{}); err != nil {
			klog.Errorf("accept device error: %v", err)
		}
	}

	ext := extensions.NewDefaultExtensionHost(man, &extensions.Options{
		ReportInterval: options.ReportInterval,
		GetMeta: func() map[string]string {
			return map[string]string{}
		},
		OnDiscovery: func(ctx context.Context, from string, data extensions.ReportContent) error {
			return forwardReport(ctx, man, data)
		},
	})

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		_, _, err := secureServingInfo.Serve(grpc.NewHandler(onAccept), 10*time.Second, ctx.Done())
		if err != nil {
			klog.Errorf("failed to start secure server: %v", err)
			return err
		}
		return nil
	})
	eg.Go(func() error {
		clientTlsConfig := &tls.Config{InsecureSkipVerify: true}
		return tunnel.Retry(ctx, func(ctx context.Context) error {
			klog.Infof("connecting upstream %s", options.Upstream.Addr)
			dev, err := grpc.Open(ctx, options.Upstream.Addr, clientTlsConfig)
			if err != nil {
				klog.Errorf("open upstream error: %v", err)
				return err
			}
			if err := man.Connect(ctx, dev, tunnel.ConnectOptions{
				IsUpstream:             true,
				RouteAdvertiseInterval: options.ReportInterval,
				Token:                  options.Token,
			}); err != nil {
				klog.Errorf("connect upstream error: %v", err)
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

func forwardReport(ctx context.Context, man tunnel.Manager, data extensions.ReportContent) error {
	data.Via = append(data.Via, man.LocalAddr().String())
	cli := &http.Client{Transport: man.Transport()}
	for _, iface := range man.Interfaces(tunnel.WithUpstream()) {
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
	ifaces := a.man.Interfaces(tunnel.WithUpstream())
	if len(ifaces) == 0 {
		return nil
	}
	iface := ifaces[0]
	if a.cli == nil {
		a.cli = &http.Client{Transport: a.man.Transport()}
	}
	data := &extensions.AuthenticationContent{
		Identifier: id,
		Challenge:  challenge,
		Value:      value,
		Options:    tunnel.ConnectOptions{},
	}
	return extensions.JSONPost(a.cli, ctx, iface.Addr(), "auth", data)
}

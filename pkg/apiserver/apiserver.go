package apiserver

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/spf13/pflag"
	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/runtime/serializer/json"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/apiserver/pkg/endpoints/openapi"
	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/dynamiccertificates"
	genericoptions "k8s.io/apiserver/pkg/server/options"
	serverstorage "k8s.io/apiserver/pkg/server/storage"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	"k8s.io/component-base/cli/flag"
	"k8s.io/component-base/logs"
	logsapi "k8s.io/component-base/logs/api/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	devicerest "xiaoshiai.cn/edge/pkg/apiserver/device/rest"
	edgeschema "xiaoshiai.cn/edge/pkg/apiserver/schema"
	"xiaoshiai.cn/edge/pkg/controller"
	"xiaoshiai.cn/edge/pkg/extensions"
	edgeopenapi "xiaoshiai.cn/edge/pkg/generated/openapi"
	"xiaoshiai.cn/edge/pkg/tunnel"
	"xiaoshiai.cn/edge/pkg/tunnel/transport/grpc"
)

const DefaultEtcdPathPrefix = "/opengems"

type Options struct {
	Edge          *EdgeServerOptions
	SecureServing *genericoptions.SecureServingOptionsWithLoopback
	Etcd          *genericoptions.EtcdOptions
	Logs          *logs.Options
}

type EdgeServerOptions struct {
	Listen          string
	DeviceID        string
	AutoCreate      bool
	AllowEmptyToken bool
}

func NewEdgeServerOptions() *EdgeServerOptions {
	return &EdgeServerOptions{
		Listen:          ":5001",
		DeviceID:        "00000000-0000-0000-0000-000000000000",
		AutoCreate:      true,
		AllowEmptyToken: true,
	}
}

func (o *EdgeServerOptions) AddFlags(fs *pflag.FlagSet) {
	fs.StringVar(&o.Listen, "edge-listen", o.Listen, "The address to edge tranport listen on.")
	fs.StringVar(&o.DeviceID, "device-id", o.DeviceID, "The device id.")
	fs.BoolVar(&o.AutoCreate, "edge-auto-create", o.AutoCreate, "Auto create device if not exists.")
	fs.BoolVar(&o.AllowEmptyToken, "edge-allow-empty-token", o.AllowEmptyToken, "Allow empty token.")
}

func NewDefaultOptions() *Options {
	secureServing := genericoptions.NewSecureServingOptions().WithLoopback()
	secureServing.ServerCert = genericoptions.GeneratableKeyCert{
		PairName:      "edge-apiserver",
		CertDirectory: "certificates",
	}
	// codec := edgeschema.Codecs.LegacyCodec(edgev1.SchemeGroupVersion)

	jsonserialize := json.NewSerializerWithOptions(
		json.DefaultMetaFactory,
		edgeschema.Scheme,
		edgeschema.Scheme,
		json.SerializerOptions{},
	)
	codec := edgeschema.Codecs.CodecForVersions(
		jsonserialize,
		jsonserialize,
		edgev1.SchemeGroupVersion,
		edgev1.SchemeGroupVersion,
	)
	return &Options{
		SecureServing: secureServing,
		Edge:          NewEdgeServerOptions(),
		Etcd:          genericoptions.NewEtcdOptions(storagebackend.NewDefaultConfig(DefaultEtcdPathPrefix, codec)),
		Logs:          logs.NewOptions(),
	}
}

func (o *Options) Validate() []error {
	errors := []error{}
	errors = append(errors, o.Etcd.Validate()...)
	errors = append(errors, o.SecureServing.Validate()...)
	return errors
}

func (o *Options) AddFlags(fs *pflag.FlagSet) {
	o.SecureServing.AddFlags(fs)
	o.Etcd.AddFlags(fs)
	o.Edge.AddFlags(fs)
	logsapi.AddFlags(o.Logs, fs)
}

func Run(ctx context.Context, options *Options) error {
	cfg, err := NewConfig(options)
	if err != nil {
		return err
	}
	server, err := cfg.Complete().New()
	if err != nil {
		return err
	}
	eg, ctx := errgroup.WithContext(ctx)
	if server.Manager != nil {
		eg.Go(func() error {
			transport := grpc.NewTransport()
			tlscfg, err := TlsConfigFrom(ctx, server.GenericAPIServer.SecureServingInfo)
			if err != nil {
				klog.Errorf("failed to create tls config: %v", err)
				return err
			}
			if err := transport.Listen(ctx, options.Edge.Listen, tlscfg, func(d tunnel.Device) {
				if err := server.Manager.Connect(ctx, d, tunnel.ConnectOptions{}); err != nil {
					klog.Errorf("connect device error: %s", err)
				}
			}); err != nil {
				klog.Errorf("listen edge error: %s", err)
				return err
			}
			return nil
		})
	}
	if server.Extensions != nil {
		eg.Go(func() error {
			if err := server.Extensions.Run(ctx); err != nil {
				klog.Errorf("run extension error: %s", err)
				return err
			}
			return nil
		})
	}
	eg.Go(func() error {
		if err := server.GenericAPIServer.PrepareRun().Run(ctx.Done()); err != nil {
			klog.Errorf("run apiserver error: %s", err)
			return err
		}
		return nil
	})
	return eg.Wait()
}

func NewConfig(o *Options) (*Config, error) {
	genericConfig := genericapiserver.NewConfig(edgeschema.Codecs)

	resourceConfig := serverstorage.NewResourceConfig()
	resourceConfig.EnableVersions(edgev1.SchemeGroupVersion)
	genericConfig.MergedResourceConfig = resourceConfig

	genericConfig.OpenAPIV3Config = genericapiserver.DefaultOpenAPIV3Config(
		edgeopenapi.GetOpenAPIDefinitions,
		openapi.NewDefinitionNamer(edgeschema.Scheme))

	if err := o.SecureServing.MaybeDefaultWithSelfSignedCerts("edge-apiserver", nil, nil); err != nil {
		return nil, fmt.Errorf("error creating self-signed certificates: %v", err)
	}

	if err := o.SecureServing.ApplyTo(&genericConfig.SecureServing, &genericConfig.LoopbackClientConfig); err != nil {
		return nil, err
	}
	if err := o.Etcd.ApplyTo(genericConfig); err != nil {
		return nil, err
	}
	cfg := &Config{
		GenericConfig: genericConfig,
		ExtraConfig: ExtraConfig{
			Edge: o.Edge,
		},
	}
	return cfg, nil
}

// ExtraConfig holds custom apiserver config
type ExtraConfig struct {
	Edge *EdgeServerOptions
}

// Config defines the config for the apiserver
type Config struct {
	GenericConfig *genericapiserver.Config
	ExtraConfig   ExtraConfig
}

// EdgeServer contains state for a Kubernetes cluster master/api server.
type EdgeServer struct {
	GenericAPIServer *genericapiserver.GenericAPIServer
	Extensions       extensions.ExtensionHost
	Manager          tunnel.Manager
}

type completedConfig struct {
	GenericConfig genericapiserver.CompletedConfig
	ExtraConfig   *ExtraConfig
}

// CompletedConfig embeds a private pointer that cannot be instantiated outside of this package.
type CompletedConfig struct {
	*completedConfig
}

// Complete fills in any fields not set that are required to have valid data. It's mutating the receiver.
func (cfg *Config) Complete() CompletedConfig {
	c := completedConfig{
		GenericConfig: cfg.GenericConfig.Complete(nil),
		ExtraConfig:   &cfg.ExtraConfig,
	}
	c.GenericConfig.Version = &version.Info{Major: "1", Minor: "0"}
	return CompletedConfig{&c}
}

// New returns a new instance of WardleServer from the given config.
func (c completedConfig) New() (*EdgeServer, error) {
	genericServer, err := c.GenericConfig.New("edge-apiserver", genericapiserver.NewEmptyDelegate())
	if err != nil {
		return nil, err
	}
	s := &EdgeServer{GenericAPIServer: genericServer}
	devicerest := devicerest.RESTStorageProvider{}
	apiGroupInfo, err := devicerest.NewRESTStorage(c.GenericConfig.MergedResourceConfig, c.GenericConfig.RESTOptionsGetter)
	if err != nil {
		return nil, err
	}
	if err := s.GenericAPIServer.InstallAPIGroup(&apiGroupInfo); err != nil {
		return nil, err
	}
	if err := c.installEdge(s); err != nil {
		return nil, err
	}
	return s, nil
}

func (c completedConfig) installEdge(s *EdgeServer) error {
	restConfig := s.GenericAPIServer.LoopbackClientConfig
	cluster, err := cluster.New(restConfig, func(o *cluster.Options) {
		o.Scheme = edgeschema.Scheme
	})
	if err != nil {
		return err
	}
	deviceStatusController, err := controller.NewDeviceStatusController(cluster, &controller.Options{
		AllowUnknownDevice: c.ExtraConfig.Edge.AutoCreate,
		AllowEmptyToken:    c.ExtraConfig.Edge.AllowEmptyToken,
	})
	if err != nil {
		return err
	}

	devauthn := tunnel.AuthenticatorFunc(deviceStatusController.OnAuthDevice)
	tunoptions := &tunnel.Options{
		Authenticator: devauthn,
		Eventer:       tunnel.EventerFunc(deviceStatusController.OnTunnelEvent),
	}
	man, err := tunnel.NewManager(c.ExtraConfig.Edge.DeviceID, tunoptions)
	if err != nil {
		return err
	}
	ext := extensions.NewDefaultExtensionHost(man, &extensions.Options{
		OnDiscovery: deviceStatusController.OnRecvReport,
	})
	ext.Install(extensions.NewAuthExtension(devauthn))

	s.Extensions = ext
	s.Manager = man

	s.GenericAPIServer.AddPostStartHookOrDie("start-edge-components", func(c genericapiserver.PostStartHookContext) error {
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-c.StopCh
			cancel()
		}()
		go cluster.Start(ctx)
		go deviceStatusController.Run(ctx)
		return nil
	})
	return nil
}

func TlsConfigFrom(ctx context.Context, s *genericapiserver.SecureServingInfo) (*tls.Config, error) {
	tlsConfig := &tls.Config{
		// Can't use SSLv3 because of POODLE and BEAST
		// Can't use TLSv1.0 because of POODLE and BEAST using CBC cipher
		// Can't use TLSv1.1 because of RC4 cipher usage
		MinVersion: tls.VersionTLS12,
		// enable HTTP2 for go's 1.7 HTTP Server
		NextProtos: []string{"h2", "http/1.1"},
	}

	// these are static aspects of the tls.Config
	if s.DisableHTTP2 {
		klog.Info("Forcing use of http/1.1 only")
		tlsConfig.NextProtos = []string{"http/1.1"}
	}
	if s.MinTLSVersion > 0 {
		tlsConfig.MinVersion = s.MinTLSVersion
	}
	if len(s.CipherSuites) > 0 {
		tlsConfig.CipherSuites = s.CipherSuites
		insecureCiphers := flag.InsecureTLSCiphers()
		for i := 0; i < len(s.CipherSuites); i++ {
			for cipherName, cipherID := range insecureCiphers {
				if s.CipherSuites[i] == cipherID {
					klog.Warningf("Use of insecure cipher '%s' detected.", cipherName)
				}
			}
		}
	}

	if s.ClientCA != nil {
		// Populate PeerCertificates in requests, but don't reject connections without certificates
		// This allows certificates to be validated by authenticators, while still allowing other auth types
		tlsConfig.ClientAuth = tls.RequestClientCert
	}

	if s.ClientCA != nil || s.Cert != nil || len(s.SNICerts) > 0 {
		dynamicCertificateController := dynamiccertificates.NewDynamicServingCertificateController(
			tlsConfig,
			s.ClientCA,
			s.Cert,
			s.SNICerts,
			nil, // TODO see how to plumb an event recorder down in here. For now this results in simply klog messages.
		)

		if s.ClientCA != nil {
			s.ClientCA.AddListener(dynamicCertificateController)
		}
		if s.Cert != nil {
			s.Cert.AddListener(dynamicCertificateController)
		}
		// start controllers if possible
		if controller, ok := s.ClientCA.(dynamiccertificates.ControllerRunner); ok {
			// runonce to try to prime data.  If this fails, it's ok because we fail closed.
			// Files are required to be populated already, so this is for convenience.
			if err := controller.RunOnce(ctx); err != nil {
				klog.Warningf("Initial population of client CA failed: %v", err)
			}

			go controller.Run(ctx, 1)
		}
		if controller, ok := s.Cert.(dynamiccertificates.ControllerRunner); ok {
			// runonce to try to prime data.  If this fails, it's ok because we fail closed.
			// Files are required to be populated already, so this is for convenience.
			if err := controller.RunOnce(ctx); err != nil {
				klog.Warningf("Initial population of default serving certificate failed: %v", err)
			}

			go controller.Run(ctx, 1)
		}
		for _, sniCert := range s.SNICerts {
			sniCert.AddListener(dynamicCertificateController)
			if controller, ok := sniCert.(dynamiccertificates.ControllerRunner); ok {
				// runonce to try to prime data.  If this fails, it's ok because we fail closed.
				// Files are required to be populated already, so this is for convenience.
				if err := controller.RunOnce(ctx); err != nil {
					klog.Warningf("Initial population of SNI serving certificate failed: %v", err)
				}

				go controller.Run(ctx, 1)
			}
		}

		// runonce to try to prime data.  If this fails, it's ok because we fail closed.
		// Files are required to be populated already, so this is for convenience.
		if err := dynamicCertificateController.RunOnce(); err != nil {
			klog.Warningf("Initial population of dynamic certificates failed: %v", err)
		}
		go dynamicCertificateController.Run(1, ctx.Done())

		tlsConfig.GetConfigForClient = dynamicCertificateController.GetConfigForClient
	}

	return tlsConfig, nil
}

package tunnel

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

const NetworkTunnel = "tunnel"

type Manager interface {
	Dial(ctx context.Context, network, addr string) (net.Conn, error)
	Listen(network, address string) (net.Listener, error)
	Connect(ctx context.Context, dev Device, options ConnectOptions) error
	Interfaces() []Interface
	LocalAddress() string
	DefaultInterfaces() []Interface
	Transport() http.RoundTripper
}

type ConnectOptions struct {
	Token                  string
	RouteAdvertiseInterval time.Duration // 0 means no advertise
	IsUpstream             bool
}

type Options struct {
	Authenticator Authenticator
	Eventer       Eventer
}

func NewManager(addr string, options *Options) (*DefaultManager, error) {
	if addr == "" {
		return nil, errors.New("addr is empty")
	}
	m := &DefaultManager{
		ifaces:  NewDict[string, *RouteableInterface](),
		authn:   options.Authenticator,
		eventer: options.Eventer,
	}
	m.local = NewLocal(addr, m.output)
	return m, nil
}

var _ Manager = (*DefaultManager)(nil)

type DefaultManager struct {
	authn   Authenticator
	eventer Eventer
	ifaces  *Dict[string, *RouteableInterface]
	local   *LocalInterface
}

// Transport implements Manager.
func (c *DefaultManager) Transport() http.RoundTripper {
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			network = NetworkTunnel
			return c.Dial(ctx, network, addr)
		},
	}
}

// Address implements Manager.
func (c *DefaultManager) LocalAddress() string {
	return c.local.addr
}

// DefaultInterfaces implements Manager.
func (c *DefaultManager) DefaultInterfaces() []Interface {
	items := []Interface{}
	for _, iface := range c.ifaces.Values() {
		if iface.isdeault {
			items = append(items, iface)
		}
	}
	return items
}

// Dial implements Manager.
func (c *DefaultManager) Dial(ctx context.Context, network string, addr string) (net.Conn, error) {
	return c.local.Dial(ctx, network, addr)
}

// Listen implements Manager.
func (c *DefaultManager) Listen(network string, address string) (net.Listener, error) {
	return c.local.Listen(network, address)
}

func (d *DefaultManager) Interfaces() []Interface {
	items := make([]Interface, 0, d.ifaces.Len())
	d.ifaces.Range(func(key string, value *RouteableInterface) bool {
		items = append(items, value)
		return true
	})
	return items
}

func (d *DefaultManager) Connect(ctx context.Context, dev Device, options ConnectOptions) error {
	iface, err := AuthDevice(ctx, d.authn, d.local.addr, options.Token, dev, options)
	if err != nil {
		return err
	}
	return d.serve(ctx, iface, options)
}

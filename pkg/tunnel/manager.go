package tunnel

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/quic-go/quic-go"
)

var EdgeRootAddr = EdgeAddr{Addr: "00000000-0000-0000-0000-000000000000"}

const NetworkEdge = "edge"

type ListInterfaceOptions struct {
	IsUpstream bool
}

type ListInterfaceOption func(o *ListInterfaceOptions)

func WithUpstream() ListInterfaceOption {
	return func(o *ListInterfaceOptions) {
		o.IsUpstream = true
	}
}

type Manager interface {
	Connect(ctx context.Context, dev Device, options ConnectOptions) error
	Interfaces(options ...ListInterfaceOption) []Interface
	LocalAddr() net.Addr

	Serve(ctx context.Context, tlsConfig *tls.Config, handler http.Handler) error
	Transport() http.RoundTripper
}

type Dialer struct{}

type ConnectOptions struct {
	Token                  string
	RouteAdvertiseInterval time.Duration // 0 means no advertise
	IsUpstream             bool
}

type Options struct{}

func NewManager(ctx context.Context, addr string, options *Options) (*DefaultManager, error) {
	if addr == "" {
		return nil, errors.New("addr is empty")
	}
	m := &DefaultManager{
		ifaces: NewDict[string, *RouteableInterface](),
		laddr:  EdgeAddr{Addr: addr},
	}
	m.mainPacketConn = &PacketConn{
		rx:     make(chan Packet),
		local:  m,
		laddr:  EdgeAddr{Addr: addr},
		closed: ctx.Done(),
	}
	return m, nil
}

var _ Manager = (*DefaultManager)(nil)

type DefaultManager struct {
	Authn          Authenticator
	Eventer        Eventer
	ifaces         *Dict[string, *RouteableInterface]
	laddr          net.Addr
	mainPacketConn *PacketConn
	http3Transport http.RoundTripper
	quickTransport *quic.Transport
}

func (c *DefaultManager) LocalAddr() net.Addr {
	return c.laddr
}

func (d *DefaultManager) Interfaces(opts ...ListInterfaceOption) []Interface {
	opt := &ListInterfaceOptions{}
	for _, o := range opts {
		o(opt)
	}

	items := make([]Interface, 0, d.ifaces.Len())
	d.ifaces.Range(func(key string, value *RouteableInterface) bool {
		if opt.IsUpstream {
			if value.isdeault {
				items = append(items, value)
			}
		} else {
			items = append(items, value)
		}
		return true
	})
	return items
}

func (d *DefaultManager) Connect(ctx context.Context, dev Device, options ConnectOptions) error {
	defer dev.Close()
	iface, err := AuthDevice(ctx, d.Authn, d.laddr.String(), options.Token, dev, options)
	if err != nil {
		return err
	}
	return d.serve(ctx, iface, options)
}

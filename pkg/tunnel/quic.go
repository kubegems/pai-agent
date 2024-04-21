package tunnel

import (
	"context"
	"crypto/tls"
	"net/http"
	"strings"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func (c *DefaultManager) Serve(ctx context.Context, tlsConfig *tls.Config, handler http.Handler) error {
	tlsConfig = http3.ConfigureTLSConfig(tlsConfig)
	s := http3.Server{TLSConfig: tlsConfig, Handler: handler}

	ln, err := c.QuicTransport().ListenEarly(tlsConfig, nil)
	if err != nil {
		return err
	}
	return s.ServeListener(ln)
}

func (c *DefaultManager) Transport() http.RoundTripper {
	if c.http3Transport == nil {
		c.http3Transport = &http3.RoundTripper{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			Dial: func(ctx context.Context, addr string, tlsCfg *tls.Config, cfg *quic.Config) (quic.EarlyConnection, error) {
				if i := strings.LastIndex(addr, ":"); i > 0 {
					addr = addr[:i]
				}
				return c.QuicTransport().DialEarly(ctx, EdgeAddr{Addr: addr}, tlsCfg, cfg)
			},
		}
	}
	return c.http3Transport
}

func (c *DefaultManager) QuicTransport() *quic.Transport {
	if c.quickTransport == nil {
		c.quickTransport = &quic.Transport{Conn: c.mainPacketConn}
	}
	return c.quickTransport
}

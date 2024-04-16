package tcp

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"

	"xiaoshiai.cn/edge/pkg/tunnel"
)

var _ tunnel.Transport = (*TCPTransport)(nil)

type TCPDevice struct {
	conn net.Conn
	enc  *json.Encoder
	dec  *json.Decoder
}

func (d *TCPDevice) Close() error {
	return d.conn.Close()
}

func (d *TCPDevice) Recv(pkt *tunnel.Packet) error {
	return d.dec.Decode(pkt)
}

func (d *TCPDevice) Send(pkt *tunnel.Packet) error {
	return d.enc.Encode(pkt)
}

type TCPTransport struct {
	ctx    context.Context
	accept chan *TCPDevice
}

func (t *TCPTransport) Open(ctx context.Context, addr string, tlsconfig *tls.Config) (tunnel.Device, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tlsconfig != nil {
		conn = tls.Client(conn, &tls.Config{InsecureSkipVerify: true})
	}
	return &TCPDevice{conn: conn, enc: json.NewEncoder(conn), dec: json.NewDecoder(conn)}, nil
}

func (t *TCPTransport) Listen(ctx context.Context, addr string, tlsconfig *tls.Config, onaccept func(tunnel.Device)) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	if tlsconfig != nil {
		ln = tls.NewListener(ln, tlsconfig)
	}

	for {
		defer ln.Close()
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		d := &TCPDevice{
			conn: conn,
			enc:  json.NewEncoder(conn),
			dec:  json.NewDecoder(conn),
		}
		go onaccept(d)
	}
}

package grpc

import (
	context "context"
	"crypto/tls"
	"log/slog"
	"net"
	"time"

	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"xiaoshiai.cn/edge/pkg/tunnel"
)

var _ tunnel.Transport = (*GRPCTransport)(nil)

func NewTransport() *GRPCTransport {
	return &GRPCTransport{}
}

type GRPCTransport struct {
	UnimplementedPeerServer
	accept func(tunnel.Device)
}

// Open implements tunnel.Transport.
func (g *GRPCTransport) Open(ctx context.Context, addr string, tlsconfig *tls.Config) (tunnel.Device, error) {
	dialoptions := []grpc.DialOption{}
	if tlsconfig != nil {
		dialoptions = append(dialoptions,
			grpc.WithTransportCredentials(credentials.NewTLS(tlsconfig)))
	} else {
		dialoptions = append(dialoptions,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	c, err := grpc.DialContext(ctx, addr, dialoptions...)
	if err != nil {
		return nil, err
	}
	go func() {
		<-ctx.Done()
		c.Close()
	}()

	stream, err := NewPeerClient(c).Tunnel(ctx)
	if err != nil {
		return nil, err
	}
	dev := &GRPCDevice[Peer_TunnelClient]{
		stream: stream,
		close:  stream.CloseSend,
	}
	return dev, nil
}

// Listen implements tunnel.Transport.
func (g *GRPCTransport) Listen(ctx context.Context, addr string, tls *tls.Config, accept func(tunnel.Device)) error {
	serveroptions := []grpc.ServerOption{
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: time.Hour}),
	}
	if tls != nil {
		serveroptions = append(serveroptions, grpc.Creds(credentials.NewTLS(tls)))
	}
	grpcServer := grpc.NewServer(serveroptions...)

	RegisterPeerServer(grpcServer, g)

	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer lis.Close()

	go func() {
		<-ctx.Done()
		grpcServer.Stop()
	}()
	slog.Info("starting grpc server", "addr", lis.Addr().String())
	g.accept = accept
	return grpcServer.Serve(lis)
}

func (g *GRPCTransport) Tunnel(server Peer_TunnelServer) error {
	dev := &GRPCDevice[Peer_TunnelServer]{
		stream: server,
		close:  func() error { return nil },
	}
	g.accept(dev)
	return nil
}

type grpcstream interface {
	Send(*Packet) error
	Recv() (*Packet, error)
}

type GRPCDevice[T grpcstream] struct {
	stream T
	close  func() error
}

func (d *GRPCDevice[T]) Send(pkt *tunnel.Packet) error {
	return d.stream.Send(&Packet{
		Kind: int64(pkt.Kind),
		Src:  pkt.Src,
		Dest: pkt.Dest,
		Data: pkt.Data,
	})
}

func (d *GRPCDevice[T]) Recv(pkt *tunnel.Packet) error {
	item, err := d.stream.Recv()
	if err != nil {
		return err
	}
	pkt.Kind = tunnel.PacketKind(item.Kind)
	pkt.Src = item.Src
	pkt.Dest = item.Dest
	pkt.Data = item.Data
	return nil
}

func (d *GRPCDevice[T]) Close() error {
	return d.close()
}

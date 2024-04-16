package tunnel

import (
	"context"
	"crypto/tls"
	"encoding/json"
)

type Transport interface {
	Listen(ctx context.Context, addr string, tls *tls.Config, accept func(Device)) error
	Open(ctx context.Context, addr string, tls *tls.Config) (Device, error)
}

type Interface interface {
	Device
	Addr() string
}

type Device interface {
	Recv(pkt *Packet) error
	Send(pkt *Packet) error
	Close() error
}

const (
	PacketKindUnknown PacketKind = iota
	PacketKindData
	PacketKindAuth
	PacketKindRoute
	PacketKindCtrl
)

type PacketKind int

type Packet struct {
	Kind PacketKind
	Src  string
	Dest string
	Data []byte
}

func PacketEncode(pkt *Packet, kind PacketKind, src, dest string, data any) *Packet {
	pkt.Kind = kind
	pkt.Src = src
	pkt.Dest = dest
	raw, _ := json.Marshal(data)
	pkt.Data = raw
	return pkt
}

func PacketDecode[T any](pkt *Packet, into T) T {
	_ = json.Unmarshal(pkt.Data, into)
	return into
}

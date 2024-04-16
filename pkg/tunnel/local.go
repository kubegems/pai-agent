package tunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	ConnDataKindUnknown = iota
	ConnDataKindOpen
	ConnDataKindAccept
	ConnDataKindData
	ConnDataKindClose
)

type ConnData struct {
	Kind     int
	SrcPort  int64
	DestPort int64
	Data     []byte
	Error    string
}

func enc(data any) []byte {
	json, _ := json.Marshal(data)
	return json
}

func dec[T any](data []byte, into T) T {
	json.Unmarshal(data, into)
	return into
}

type connmeta struct {
	src, dest           string
	localport, destport int64
}

func (c connmeta) reversed() connmeta {
	return connmeta{
		src:       c.dest,
		dest:      c.src,
		localport: c.destport,
		destport:  c.localport,
	}
}

type LocalInterface struct {
	addr        string
	output      func(pkt *Packet) error
	portsmap    *BitMap
	connections *Dict[connmeta, *Connection]
	listeners   *Dict[int64, *Listener]
}

func NewLocal(addr string, output func(pkt *Packet) error) *LocalInterface {
	return &LocalInterface{
		addr:        addr,
		connections: NewDict[connmeta, *Connection](),
		listeners:   NewDict[int64, *Listener](),
		output:      output,
		portsmap:    NewBitMap(65535),
	}
}

func (l *LocalInterface) Listen(network, address string) (net.Listener, error) {
	if network != NetworkTunnel {
		return nil, fmt.Errorf("unsupported network %s, only tunnel is supported", network)
	}
	addr, port, err := parseAddr(address)
	if err != nil {
		return nil, err
	}
	if addr != "" && addr != l.addr {
		return nil, fmt.Errorf("no such interface %s", addr)
	}
	if l.listeners.Exists(port) {
		return nil, fmt.Errorf("listen on port %d already exists", port)
	}
	ln := &Listener{
		m:         l,
		addr:      l.addr,
		port:      port,
		accpectch: make(chan net.Conn, 1),
	}
	l.listeners.Set(port, ln)
	slog.Info("new listener", "addr", ln.Addr())
	return ln, nil
}

func parseAddr(address string) (string, int64, error) {
	splites := strings.Split(address, ":")
	dest, port := "", int64(0)
	if len(splites) == 1 {
		dest = splites[0]
	} else if len(splites) == 2 {
		dest = splites[0]
		// port, _ = strconv.Atoi(splites[1])
		parsedport, err := strconv.ParseInt(splites[1], 10, 64)
		if err != nil {
			return "", 0, errors.New("invalid address")
		}
		return dest, parsedport, nil
	} else {
		return "", 0, errors.New("invalid address")
	}
	return dest, port, nil
}

func (c *LocalInterface) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	if network != NetworkTunnel {
		return nil, fmt.Errorf("unsupported network %s, only tunnel is supported", network)
	}
	dest, port, err := parseAddr(address)
	if err != nil {
		return nil, err
	}
	if _, ok := ctx.Deadline(); !ok {
		timeoutctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		ctx = timeoutctx
	}
	conn, err := c.newdest(dest, int64(port))
	if err != nil {
		return nil, err
	}
	slog.Debug("dial", "addr", dest, "port", port)
	if err := conn.send(ConnDataKindOpen, nil, ""); err != nil {
		return nil, err
	}
	select {
	case ack, ok := <-conn.recv:
		if !ok {
			_ = conn.Close()
			return nil, net.ErrClosed
		}
		if ack.msg != "" {
			_ = conn.Close()
			return nil, errors.New(ack.msg)
		}
		return conn, nil
	case <-ctx.Done():
		_ = conn.Close()
		return nil, ctx.Err()
	}
}

func (l *LocalInterface) onDeviceLost(iface Interface) {
	slog.Debug("device lost", "iface", iface.Addr())
	for _, conn := range l.connections.Values() {
		if conn.meta.dest == iface.Addr() {
			slog.Debug("close connection", "meta", conn.meta)
			conn.Close()
		}
	}
}

func (c *LocalInterface) newdest(dest string, port int64) (*Connection, error) {
	return c.new(connmeta{
		src:       c.addr,
		dest:      dest,
		localport: c.randport(),
		destport:  port,
	})
}

func (c *LocalInterface) randport() int64 {
	// rand select a port from 30000 - 65535
	for {
		port := rand.Intn(65535-30000) + 30000
		if !c.portsmap.Get(port) {
			c.portsmap.Set(port)
			return int64(port)
		}
	}
}

func (c *LocalInterface) new(connmeta connmeta) (*Connection, error) {
	if c.connections.Exists(connmeta) {
		return nil, errors.New("connection already exists")
	}
	conn := &Connection{
		m:    c,
		meta: connmeta,
		recv: make(chan recvdata, 128),
	}
	c.connections.Set(connmeta, conn)
	return conn, nil
}

func (c *LocalInterface) send(meta connmeta, kind int, data []byte, err string) error {
	pkt := &Packet{
		Kind: PacketKindData,
		Src:  meta.src,
		Dest: meta.dest,
		Data: enc(&ConnData{
			Kind:     kind,
			DestPort: meta.destport,
			SrcPort:  meta.localport,
			Data:     data,
			Error:    err,
		}),
	}
	return c.output(pkt)
}

func (d *LocalInterface) recv(meta connmeta, kind int, data []byte, err string) error {
	meta = meta.reversed()
	switch kind {
	case ConnDataKindClose:
		d.close(meta)
	case ConnDataKindOpen:
		d.accept(meta)
	case ConnDataKindAccept:
		d.opened(meta)
	case ConnDataKindData:
		d.recvdata(meta, data, err)
	}
	return nil
}

func (c *LocalInterface) get(src, dest string, local, remote int64) (*Connection, bool) {
	connmeta := connmeta{
		src:       src,
		dest:      dest,
		localport: local,
		destport:  remote,
	}
	return c.connections.Get(connmeta)
}

func (c *LocalInterface) close(meta connmeta) {
	conn, ok := c.connections.Get(meta)
	if !ok {
		return
	}
	slog.Debug("connection closed", "meta", meta)
	conn.Close()
}

func (c *LocalInterface) sendclosed(meta connmeta, msg string) {
	c.send(meta, ConnDataKindClose, nil, msg)
}

func (c *LocalInterface) recvdata(meta connmeta, data []byte, err string) {
	conn, ok := c.connections.Get(meta)
	if !ok {
		c.sendclosed(meta, "connection not found")
		slog.Error("connection not found", "conn", meta)
		return
	}
	select {
	case conn.recv <- recvdata{data: data, msg: err}:
	default:
		c.sendclosed(meta, "connection not found")
		slog.Error("recv channel full", "conn", meta)
	}
}

func (c *LocalInterface) opened(meta connmeta) {
	conn, ok := c.connections.Get(meta)
	if !ok {
		return
	}
	select {
	case conn.recv <- recvdata{}:
		slog.Debug("connection opened", "conn", meta)
	default:
		slog.Error("opened:recv channel full", "conn", meta)
	}
}

func (c *LocalInterface) accept(meta connmeta) {
	ln, ok := c.listeners.Get(meta.localport)
	if !ok {
		slog.Error("listener not found", "conn", meta)
		return
	}
	conn, err := c.new(meta)
	if err != nil {
		slog.Error("new connection failed", "conn", meta)
		return
	}
	select {
	case ln.accpectch <- conn:
		slog.Debug("connection accepted", "conn", meta)
		conn.send(ConnDataKindAccept, nil, "")
	default:
		slog.Debug("connection accepted: channel full", "conn", meta)
		conn.Close()
	}
}

type recvdata struct {
	data []byte
	msg  string
}

type Connection struct {
	m      *LocalInterface
	meta   connmeta
	closed bool
	recv   chan recvdata
	rdata  bytes.Buffer
}

func (c *Connection) send(kind int, data []byte, err string) error {
	return c.m.send(c.meta, kind, data, err)
}

// Close implements net.Conn.
func (c *Connection) Close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	select {
	case <-c.recv:
	default:
		close(c.recv)
	}
	c.m.connections.Remove(c.meta)
	c.m.portsmap.Clear(int(c.meta.localport))
	c.m.sendclosed(c.meta, "closed")
	return nil
}

// Write implements net.Conn.
func (c *Connection) Write(b []byte) (n int, err error) {
	if c.closed {
		return 0, net.ErrClosed
	}
	if err := c.send(ConnDataKindData, b, ""); err != nil {
		return 0, err
	}
	return len(b), err
}

// Read implements net.Conn.
func (c *Connection) Read(b []byte) (n int, err error) {
	if c.rdata.Len() > 0 {
		return c.rdata.Read(b)
	}
	ack, ok := <-c.recv
	if !ok {
		return 0, net.ErrClosed
	}
	if ack.msg == "EOF" {
		return 0, io.EOF
	}
	if ack.msg != "" {
		return 0, errors.New(ack.msg)
	}
	if len(ack.data) == 0 {
		return 0, io.EOF
	}
	n = copy(b, ack.data)
	if n < len(ack.data) {
		c.rdata.Write(ack.data[n:])
	}
	return n, nil
}

// RemoteAddr implements net.Conn.
func (c *Connection) RemoteAddr() net.Addr {
	return Addr{
		network: NetworkTunnel,
		address: c.meta.dest + ":" + strconv.FormatInt(c.meta.destport, 10),
	}
}

// LocalAddr implements net.Conn.
func (c *Connection) LocalAddr() net.Addr {
	return Addr{
		network: NetworkTunnel,
		address: c.meta.src + ":" + strconv.FormatInt(c.meta.localport, 10),
	}
}

// SetDeadline implements net.Conn.
func (c *Connection) SetDeadline(t time.Time) error {
	if err := c.SetReadDeadline(t); err != nil {
		return err
	}
	if err := c.SetWriteDeadline(t); err != nil {
		return err
	}
	return nil
}

// SetReadDeadline implements net.Conn.
func (c *Connection) SetReadDeadline(t time.Time) error {
	return nil
}

// SetWriteDeadline implements net.Conn.
func (c *Connection) SetWriteDeadline(t time.Time) error {
	return nil
}

var _ net.Listener = &Listener{}

type Listener struct {
	m         *LocalInterface
	addr      string
	port      int64
	accpectch chan net.Conn
}

// Addr implements net.Listener.
func (l *Listener) Addr() net.Addr {
	return &Addr{
		network: NetworkTunnel,
		address: l.addr + ":" + strconv.FormatInt(l.port, 10),
	}
}

var _ net.Conn = (*Connection)(nil)

type Addr struct {
	network string
	address string
}

func (a Addr) Network() string {
	return a.network
}

func (a Addr) String() string {
	return a.address
}

// Close implements net.Listener.
func (l *Listener) Close() error {
	l.m.listeners.Remove(l.port)
	select {
	case <-l.accpectch:
	default:
		close(l.accpectch)
	}
	return nil
}

func (l *Listener) Accept() (net.Conn, error) {
	conn, ok := <-l.accpectch
	if !ok {
		return nil, errors.New("closed")
	}
	return conn, nil
}

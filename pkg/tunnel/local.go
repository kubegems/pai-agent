package tunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"time"

	"k8s.io/klog/v2"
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
	closed      chan struct{}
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
	klog.Infof("new listener %s", ln.Addr().String())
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
	klog.V(3).Infof("dial %s:%d", dest, port)
	if err := conn.send(ConnDataKindOpen, nil, ""); err != nil {
		_ = conn.Close()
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
	klog.Infof("device lost: %s", iface.Addr())
	for _, conn := range l.connections.Values() {
		if conn.meta.dest == iface.Addr() {
			klog.V(3).Infof("close connection: %v", conn.meta)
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
		m:          c,
		meta:       connmeta,
		recv:       make(chan recvdata, 1024),
		closedchan: make(chan struct{}),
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
	klog.V(3).Infof("remote connection closed: %v", meta)
	conn.Close()
}

func (c *LocalInterface) recvdata(meta connmeta, data []byte, err string) {
	conn, ok := c.connections.Get(meta)
	if !ok {
		c.send(meta, ConnDataKindClose, nil, "connection not found")
		klog.Warningf("connection not found: %v", meta)
		return
	}
	if err != "" {
		conn.Close()
		klog.V(3).Infof("connection closed: %v", meta)
		return
	}
	conn.masterWrite(data)
}

func (c *LocalInterface) opened(meta connmeta) {
	conn, ok := c.connections.Get(meta)
	if !ok {
		return
	}
	conn.masterWrite([]byte{})
}

func (c *LocalInterface) accept(meta connmeta) {
	ln, ok := c.listeners.Get(meta.localport)
	if !ok {
		klog.Errorf("listener not found: %v", meta)
		return
	}
	conn, err := c.new(meta)
	if err != nil {
		klog.Errorf("new connection failed: %v", meta)
		return
	}
	select {
	case ln.accpectch <- conn:
		klog.V(3).Infof("connection accepted: %v", meta)
		conn.send(ConnDataKindAccept, nil, "")
	default:
		klog.V(3).Infof("connection accepted: channel full: %v", meta)
		conn.Close()
	}
}

type recvdata struct {
	data []byte
	msg  string
}

type Connection struct {
	m          *LocalInterface
	meta       connmeta
	closed     bool
	recv       chan recvdata
	closedchan chan struct{}
	rdata      bytes.Buffer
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
	close(c.closedchan)
	close(c.recv)
	c.send(ConnDataKindClose, nil, "closed")
	c.m.connections.Remove(c.meta)
	c.m.portsmap.Clear(int(c.meta.localport))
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

func (c *Connection) masterWrite(b []byte) (n int, err error) {
	if c.closed {
		return 0, net.ErrClosed
	}
	select {
	case c.recv <- recvdata{data: b}:
		return len(b), nil
	case <-c.closedchan:
		return 0, net.ErrClosed
	default:
		klog.Errorf("connection buffer full: %v", c.meta)
		c.Close()
		return 0, errors.New("connection buffer full")
	}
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

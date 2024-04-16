package tunnel

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/exp/maps"
)

type RouteDataKind int

const (
	RouteDataKindInvalid RouteDataKind = iota
	RouteDataKindReferesh
	RouteDataKindAdd
	RouteDataKindRemove
)

type RouteData struct {
	Kind  RouteDataKind
	Peers []string
}

const (
	ControlDataReasonNone                = 0
	ControlDataReasonDestinationNotExist = 1
)

type ControlData struct {
	Reason  int
	Message string
}

type RouteableInterface struct {
	Interface
	isdeault bool
	lock     sync.RWMutex
	peers    map[string]struct{}
}

type Router struct {
	defaultout Interface
	interfaces map[string]*RouteableInterface
	lock       sync.RWMutex
	events     Eventer
}

func (r *DefaultManager) updateRouter(from Interface, pkt *Packet) {
	src := pkt.Src
	iface, ok := r.ifaces.Get(src)
	if !ok {
		return
	}
	data := PacketDecode(pkt, &RouteData{})
	iface.lock.Lock()
	defer iface.lock.Unlock()
	slog.Debug("route update", "src", src, "data", data)
	switch data.Kind {
	case RouteDataKindReferesh:
		newpeers := map[string]struct{}{}
		for _, peer := range data.Peers {
			newpeers[peer] = struct{}{}
		}
		iface.peers = newpeers
	case RouteDataKindAdd:
		for _, peer := range data.Peers {
			iface.peers[peer] = struct{}{}
			r.sendevent(Event{
				Addr: peer,
				Via:  from.Addr(),
				Kind: EventKindConnected,
			})
		}
	case RouteDataKindRemove:
		for _, peer := range data.Peers {
			delete(iface.peers, peer)
			r.sendevent(Event{
				Addr: peer,
				Via:  from.Addr(),
				Kind: EventKindDisconnected,
			})
		}
	}
}

func (r *DefaultManager) sendevent(e Event) {
	if r.eventer != nil {
		r.eventer.Send(e)
	}
}

func (r *DefaultManager) serve(ctx context.Context, iface Interface, options ConnectOptions) error {
	r.ifaces.Set(iface.Addr(), &RouteableInterface{Interface: iface, isdeault: options.IsUpstream})
	defer r.ifaces.Remove(iface.Addr())
	if options.IsUpstream && options.RouteAdvertiseInterval > 0 {
		go r.runAdvertise(ctx, iface, options.RouteAdvertiseInterval)
	}

	r.onDevChange(iface, true)
	defer r.onDevChange(iface, false)

	pkt := &Packet{}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			if err := iface.Recv(pkt); err != nil {
				return err
			}
			r.input(iface, pkt)
		}
	}
}

func (r *DefaultManager) runAdvertise(ctx context.Context, iface Interface, interval time.Duration) error {
	timer := time.NewTicker(0)
	defer timer.Stop()
	pkt := &Packet{}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			routedata := RouteData{
				Kind:  RouteDataKindReferesh,
				Peers: r.peers(iface),
			}
			pkt = PacketEncode(pkt, PacketKindRoute, "", iface.Addr(), routedata)
			slog.Debug("route advertise", "data", routedata)
			if err := iface.Send(pkt); err != nil {
				return err
			}
			timer.Reset(interval)
		}
	}
}

func (r *DefaultManager) peers(exclude Interface) []string {
	allpeers := map[string]struct{}{}
	r.ifaces.Range(func(key string, value *RouteableInterface) bool {
		if exclude != nil && value.Addr() == exclude.Addr() {
			return true
		}
		allpeers[value.Interface.Addr()] = struct{}{}
		value.lock.RLock()
		for peer := range value.peers {
			allpeers[peer] = struct{}{}
		}
		value.lock.RUnlock()
		return true
	})
	return maps.Keys(allpeers)
}

func (r *DefaultManager) onDevChange(iface Interface, online bool) {
	r.routeChanged(iface, online)
	if !online {
		if r.local != nil {
			r.local.onDeviceLost(iface)
		}
	}
	if online {
		r.sendevent(Event{
			Addr: iface.Addr(),
			Kind: EventKindConnected,
		})
	} else {
		r.sendevent(Event{
			Addr: iface.Addr(),
			Kind: EventKindDisconnected,
		})
	}
}

func (r *DefaultManager) routeChanged(changed Interface, online bool) {
	r.ifaces.Range(func(key string, value *RouteableInterface) bool {
		if value.Addr() == changed.Addr() || !value.isdeault {
			return true
		}
		value.Send(&Packet{
			Src:  r.local.addr,
			Dest: value.Addr(),
			Kind: PacketKindRoute,
			Data: enc(RouteData{
				Kind: func() RouteDataKind {
					if online {
						return RouteDataKindAdd
					} else {
						return RouteDataKindRemove
					}
				}(),
				Peers: []string{changed.Addr()},
			}),
		})
		return true
	})
}

func (r *DefaultManager) input(from Interface, pkt *Packet) {
	slog.Debug("input", "src", pkt.Src, "dest", pkt.Dest)
	if pkt.Kind == PacketKindUnknown {
		return
	}
	if pkt.Dest == "" || pkt.Dest == r.local.addr {
		r.localInput(from, pkt)
		slog.Debug("local", "src", pkt.Src, "dest", pkt.Dest)
		return
	}
	via := r.find(pkt.Dest)
	if via == nil {
		r.drop(from, pkt)
		return
	}
	slog.Debug("forward", "dest", pkt.Dest, "via", via.Addr())
	via.Send(pkt)
}

func (r *DefaultManager) localInput(from Interface, pkt *Packet) {
	switch pkt.Kind {
	case PacketKindRoute:
		r.updateRouter(from, pkt)
	case PacketKindCtrl:
		// ignore
	case PacketKindData:
		data := PacketDecode(pkt, &ConnData{})
		connmeta := connmeta{src: pkt.Src, dest: pkt.Dest, localport: data.SrcPort, destport: data.DestPort}
		r.local.recv(connmeta, data.Kind, data.Data, data.Error)
	}
}

func (r *DefaultManager) find(dest string) Interface {
	ifaces := r.ifaces.Values()
	if dest != "" {
		for _, iface := range ifaces {
			if iface.Addr() == dest {
				return iface
			}
			// peer match
			iface.lock.RLock()
			_, ok := iface.peers[dest]
			iface.lock.RUnlock()
			if ok {
				return iface
			}
		}
	}
	// default route
	for _, iface := range ifaces {
		if iface.isdeault {
			return iface
		}
	}
	return nil
}

func (r *DefaultManager) drop(from Interface, pkt *Packet) {
	slog.Debug("drop", "dest", pkt.Dest, "src", pkt.Src)
	from.Send(PacketEncode(pkt, PacketKindCtrl, from.Addr(), pkt.Src, ControlData{
		Reason:  ControlDataReasonDestinationNotExist,
		Message: "destination not found",
	}))
}

func (r *DefaultManager) output(pkt *Packet) error {
	via := r.find(pkt.Dest)
	if via == nil {
		return fmt.Errorf("destination: %s not found", pkt.Dest)
	}
	slog.Debug("output", "dest", pkt.Dest, "via", via.Addr())
	return via.Send(pkt)
}

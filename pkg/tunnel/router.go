package tunnel

import (
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/exp/maps"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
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

func newRouteableInterface(iface Interface, isDefault bool) *RouteableInterface {
	return &RouteableInterface{
		Interface: iface,
		isdeault:  isDefault,
		peers:     make(map[string]struct{}),
	}
}

type RouteableInterface struct {
	Interface
	isdeault bool
	lock     sync.RWMutex
	peers    map[string]struct{}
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
	klog.V(3).Infof("route update from %s: %v", src, data)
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
	r.ifaces.Set(iface.Addr(), newRouteableInterface(iface, options.IsUpstream))
	defer r.ifaces.Remove(iface.Addr())

	if options.IsUpstream && options.RouteAdvertiseInterval > 0 {
		go r.runAdvertiseTo(ctx, iface, options.RouteAdvertiseInterval)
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

func (r *DefaultManager) runAdvertiseTo(ctx context.Context, iface Interface, interval time.Duration) error {
	pkt := &Packet{}
	return wait.PollUntilContextCancel(ctx, interval, true, func(ctx context.Context) (done bool, err error) {
		routedata := RouteData{
			Kind:  RouteDataKindReferesh,
			Peers: r.peers(iface),
		}
		pkt = PacketEncode(pkt, PacketKindRoute, "", iface.Addr(), routedata)
		klog.V(3).Infof("route advertise to %s: %v", pkt.Dest, routedata)

		if err := r.output(pkt); err != nil {
			return false, err
		}
		return true, nil
	})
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
	if pkt.Kind == PacketKindUnknown {
		return
	}
	if pkt.Dest == "" || pkt.Dest == r.local.addr {
		r.localInput(from, pkt)
		klog.V(5).Infof("local input, src=%s dest=%s", pkt.Src, pkt.Dest)
		return
	}
	via := r.find(pkt.Dest)
	if via == nil {
		r.drop(from, pkt)
		return
	}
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
	klog.V(5).Infof("drop packet, src=%s, dest=%s", pkt.Src, pkt.Dest)
	from.Send(PacketEncode(pkt, PacketKindCtrl, from.Addr(), pkt.Src, ControlData{
		Reason:  ControlDataReasonDestinationNotExist,
		Message: "destination not found",
	}))
}

func (r *DefaultManager) output(pkt *Packet) error {
	klog.V(5).Infof("local out packet, src=%s, dest=%s", pkt.Src, pkt.Dest)
	if pkt.Src == "" {
		pkt.Src = r.local.addr
	}
	via := r.find(pkt.Dest)
	if via == nil {
		return fmt.Errorf("destination: %s not found", pkt.Dest)
	}
	return via.Send(pkt)
}

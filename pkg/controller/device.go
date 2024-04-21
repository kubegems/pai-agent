package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	"xiaoshiai.cn/edge/pkg/extensions"
	"xiaoshiai.cn/edge/pkg/tunnel"
)

type Options struct {
	AllowUnknownDevice bool
	AllowEmptyToken    bool
}

func NewDeviceStatusController(cluster cluster.Cluster, options *Options) (*DeviceController, error) {
	statuscontroller := &DeviceController{
		cli:        cluster.GetClient(),
		reportchan: make(chan extensions.ReportContent, 128),
		eventchan:  make(chan tunnel.Event, 128),
		options:    options,
	}
	klogr := klog.NewKlogr()
	opt := controller.Options{
		MaxConcurrentReconciles: 1,
		CacheSyncTimeout:        time.Minute,
		RecoverPanic:            ptr.To(true),
		NeedLeaderElection:      ptr.To(true),
		LogConstructor: func(request *reconcile.Request) logr.Logger {
			if request == nil {
				return klogr
			}
			return klogr.WithValues("key", request.NamespacedName.String())
		},
		Reconciler: reconcile.Func(statuscontroller.Sync),
	}
	deviceStatusController, err := controller.NewUnmanaged("edge-device-register", nil, opt)
	if err != nil {
		return nil, err
	}
	statuscontroller.controller = deviceStatusController
	if err := deviceStatusController.Watch(source.Kind(cluster.GetCache(), &edgev1.Device{}), &handler.EnqueueRequestForObject{}); err != nil {
		return nil, err
	}
	return statuscontroller, nil
}

type DeviceController struct {
	options    *Options
	reportchan chan extensions.ReportContent
	eventchan  chan tunnel.Event
	cli        client.Client
	controller controller.Controller
}

func (c *DeviceController) OnTunnelEvent(e tunnel.Event) {
	select {
	case c.eventchan <- e:
	default:
		klog.Error("tunnel event channel is full")
	}
}

func (c *DeviceController) OnAuthDevice(ctx context.Context, id, challenge, value string, options tunnel.ConnectOptions) error {
	device := &edgev1.Device{}
	if err := c.cli.Get(ctx, client.ObjectKey{Name: id}, device); err != nil {
		if errors.IsNotFound(err) {
			if c.options.AllowUnknownDevice {
				device = &edgev1.Device{ObjectMeta: metav1.ObjectMeta{Name: id}}
				if err := c.cli.Create(ctx, device); err != nil {
					return err
				}
			} else {
				return fmt.Errorf("device %s not exists", id)
			}
		}
		return err
	}
	token := device.Spec.Authentication.Token
	if token == "" {
		if c.options.AllowEmptyToken {
			return nil
		}
		return fmt.Errorf("device %s token is not initialized", id)
	}
	expect := tunnel.CalcChallege(challenge, token)
	if expect != value {
		return fmt.Errorf("invalid challenge value")
	}
	return nil
}

func (c *DeviceController) OnRecvReport(ctx context.Context, from string, data extensions.ReportContent) error {
	select {
	case c.reportchan <- data:
	default:
		klog.Error("report channel is full")
	}
	return nil
}

func (c *DeviceController) Sync(context.Context, reconcile.Request) (reconcile.Result, error) {
	return reconcile.Result{}, nil
}

func (c *DeviceController) Run(ctx context.Context) error {
	klog.Info("starting device controller")
	defer klog.Info("shutting down device controller")

	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return c.consumeEvent(ctx)
	})
	eg.Go(func() error {
		return c.consumeReport(ctx)
	})
	if c.controller != nil {
		eg.Go(func() error {
			if err := c.controller.Start(ctx); err != nil {
				klog.Errorf("device controller start error: %v", err)
				return err
			}
			return nil
		})
	}
	return eg.Wait()
}

func (c *DeviceController) consumeEvent(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-c.eventchan:
			klog.V(5).Infof("consume event: %v", e)
			device := &edgev1.Device{ObjectMeta: metav1.ObjectMeta{Name: e.Addr}}
			updated := device.DeepCopy()
			switch e.Kind {
			case tunnel.EventKindConnected:
				klog.Infof("device connected: %s", e.Addr)
				updated.Status.Tunnel.Status = edgev1.ConnectStatusConnected
				updated.Status.Tunnel.Via = e.Via
				updated.Status.Tunnel.OnlineTimestamp = ptr.To(metav1.Now())
			case tunnel.EventKindDisconnected:
				klog.Infof("device disconnected: %s", e.Addr)
				updated.Status.Tunnel.Status = edgev1.ConnectStatusDisconnected
				updated.Status.Tunnel.Via = nil
				updated.Status.Tunnel.OfflineTimestamp = ptr.To(metav1.Now())
			}
			if err := c.cli.Status().Patch(ctx, updated, client.MergeFrom(device)); err != nil {
				klog.Errorf("patch device status failed: %v", err)
			}
		}
	}
}

func (c *DeviceController) consumeReport(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case data := <-c.reportchan:
			klog.V(5).Infof("consume report: %v", data)

			device := &edgev1.Device{ObjectMeta: metav1.ObjectMeta{Name: data.Address}}
			updated := device.DeepCopy()
			updated.Status.Capability.Capability = data.Capability
			updated.Status.Capability.Metadata = data.Metadata
			updated.Status.Capability.ReportedAt = ptr.To(metav1.Now())
			if len(data.Via) != 0 {
				updated.Status.Tunnel.Via = data.Via
			}
			if err := c.cli.Status().Patch(ctx, updated, client.MergeFrom(device)); err != nil {
				klog.Errorf("patch device status failed: %v", err)
			}
		}
	}
}

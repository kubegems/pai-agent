package controller

import (
	"context"
	"fmt"
	"log/slog"

	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	edgev1 "xiaoshiai.cn/edge/apis/edge.xiaoshiai.cn/v1"
	"xiaoshiai.cn/edge/pkg/extensions"
	"xiaoshiai.cn/edge/pkg/tunnel"
)

type Options struct{}

func NewDeviceController(cli client.Client, options *Options) *DeviceController {
	return &DeviceController{
		cli:        cli,
		reportchan: make(chan extensions.ReportContent, 128),
		eventchan:  make(chan tunnel.Event, 128),
	}
}

type DeviceController struct {
	cli        client.Client
	reportchan chan extensions.ReportContent
	eventchan  chan tunnel.Event
}

func (c *DeviceController) OnTunnelEvent(e tunnel.Event) {
	select {
	case c.eventchan <- e:
	default:
		slog.Error("event channel is full")
	}
}

func (c *DeviceController) OnAuthDevice(ctx context.Context, id, challenge, value string, options tunnel.ConnectOptions) error {
	device := &edgev1.Device{}
	if err := c.cli.Get(ctx, client.ObjectKey{Name: id}, device); err != nil {
		if errors.IsNotFound(err) {
			return fmt.Errorf("device %s not found", id)
		}
		return err
	}
	token := device.Spec.Authentication.Token
	if token == "" {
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
		slog.Error("report channel is full")
	}
	return nil
}

func (c *DeviceController) Run(ctx context.Context) error {
	eg, ctx := errgroup.WithContext(ctx)
	eg.Go(func() error {
		return c.consumeEvent(ctx)
	})
	eg.Go(func() error {
		return c.consumeReport(ctx)
	})
	return eg.Wait()
}

func (c *DeviceController) consumeEvent(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e := <-c.eventchan:
			device := &edgev1.Device{ObjectMeta: metav1.ObjectMeta{Name: e.Addr}}
			updated := device.DeepCopy()
			switch e.Kind {
			case tunnel.EventKindConnected:
				slog.Info("device connected", "device", e.Addr)
				updated.Status.Tunnel.Status = edgev1.ConnectStatusConnected
				updated.Status.Tunnel.OnlineTimestamp = ptr.To(metav1.Now())
			case tunnel.EventKindDisconnected:
				slog.Info("device disconnected", "device", e.Addr)
				updated.Status.Tunnel.Status = edgev1.ConnectStatusDisconnected
				updated.Status.Tunnel.OfflineTimestamp = ptr.To(metav1.Now())
			}
			if err := c.cli.Status().Patch(ctx, updated, client.MergeFrom(device)); err != nil {
				slog.Error("patch device status", "device", updated, "err", err)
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
			slog.Info("recv report", "report", data)
			device := &edgev1.Device{ObjectMeta: metav1.ObjectMeta{Name: data.Address}}
			updated := device.DeepCopy()
			updated.Status.Capability.Capability = data.Capability
			updated.Status.Capability.Metadata = data.Metadata
			updated.Status.Capability.ReportedAt = ptr.To(metav1.Now())
			if err := c.cli.Status().Patch(ctx, updated, client.MergeFrom(device)); err != nil {
				slog.Error("patch device status", "device", updated, "err", err)
			}
		}
	}
}

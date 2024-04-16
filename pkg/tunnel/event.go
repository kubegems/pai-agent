package tunnel

import (
	"log/slog"
)

type EventKind int

const (
	EventKindUnknown EventKind = iota
	EventKindConnected
	EventKindDisconnected
)

type Event struct {
	Kind EventKind
	Addr string
	Via  string
}

type Eventer interface {
	Send(Event)
}

type EventerFunc func(Event)

func (f EventerFunc) Send(e Event) {
	f(e)
}

type LoggerEventer struct{}

func (l *LoggerEventer) Send(e Event) {
	slog.Info("tunnel event", "event", e)
}

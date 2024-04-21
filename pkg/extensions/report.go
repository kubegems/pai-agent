package extensions

import (
	"context"
	"encoding/json"
	"net/http"
)

type ReportContent struct {
	Address    string
	Metadata   map[string]string
	Capability []string
	Via        []string
}

type OnReportFunc func(ctx context.Context, from string, dis ReportContent) error

func NewReport(callback OnReportFunc) *ReportExtension {
	return &ReportExtension{OnReport: callback}
}

type ReportExtension struct {
	OnReport OnReportFunc
}

var _ Extension = (*ReportExtension)(nil)

// Name implements Extension.
func (s *ReportExtension) Name() string {
	return "report"
}

func (s *ReportExtension) HandleRequest(w http.ResponseWriter, r *http.Request) {
	meta := &ReportContent{}
	if err := json.NewDecoder(r.Body).Decode(meta); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if meta.Address == "" {
		http.Error(w, "address is empty", http.StatusBadRequest)
		return
	}
	if s.OnReport != nil {
		remote := r.RemoteAddr
		if err := s.OnReport(r.Context(), remote, *meta); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

package extensions

import (
	"net/http"
	"strings"

	"k8s.io/apiserver/pkg/endpoints/handlers/responsewriters"
	edgev1 "xiaoshiai.cn/edge/pkg/apis/edge.xiaoshiai.cn/v1"
	edgeschema "xiaoshiai.cn/edge/pkg/apiserver/schema"
	"xiaoshiai.cn/edge/pkg/terminal"
)

type SteamingService struct{}

func NewSteamingService() *SteamingService {
	return &SteamingService{}
}

func (s *SteamingService) Name() string {
	return "steaming"
}

func (s *SteamingService) Exec(resp http.ResponseWriter, req *http.Request) {
	options := &edgev1.DeviceExecOptions{}
	if err := edgeschema.ParameterCodec.DecodeParameters(req.URL.Query(), edgev1.GroupVersion, options); err != nil {
		responsewriters.WriteRawJSON(http.StatusBadRequest, responsewriters.ErrorToAPIStatus(err), resp)
		return
	}
	terminal.ServeExec(resp, req, options.Command, terminal.Options{
		Stdin:  options.Stdin,
		Stdout: options.Stdout,
		Stderr: options.Stderr,
		Tty:    options.TTY,
	})
}

func (s *SteamingService) HandleRequest(w http.ResponseWriter, r *http.Request) {
	p := strings.TrimPrefix(r.URL.Path, "/steaming")
	switch p {
	case "/exec":
		s.Exec(w, r)
	default:
		http.NotFound(w, r)
	}
}

package extensions

import (
	"encoding/json"
	"net/http"

	"xiaoshiai.cn/edge/pkg/tunnel"
)

var _ Extension = (*AuthExtension)(nil)

type AuthenticationContent struct {
	Identifier string
	Challenge  string
	Value      string
	Options    tunnel.ConnectOptions
}

type AuthExtension struct {
	Auth tunnel.Authenticator
}

func NewAuthExtension(auth tunnel.Authenticator) *AuthExtension {
	return &AuthExtension{Auth: auth}
}

// Name implements Extension.
func (a *AuthExtension) Name() string {
	return "auth"
}

// HandleRequest implements Extension.
func (a *AuthExtension) HandleRequest(w http.ResponseWriter, r *http.Request) {
	data := AuthenticationContent{}
	if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := a.Auth.Authentication(r.Context(), data.Identifier, data.Challenge, data.Value, data.Options); err != nil {
		http.Error(w, err.Error(), http.StatusUnauthorized)
		return
	}
	w.WriteHeader(http.StatusOK)
}

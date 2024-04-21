package tunnel

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"time"

	"k8s.io/klog/v2"
)

type Authenticator interface {
	// Authentication authenticates the device.
	// It use challenge and value to authenticate the device.
	// value = md5(challenge + token)
	// Implementation should check the value is correct or not.
	Authentication(ctx context.Context, id, challenge, value string, options ConnectOptions) error
}

type AuthenticatorFunc func(ctx context.Context, id, challenge, value string, options ConnectOptions) error

func (f AuthenticatorFunc) Authentication(ctx context.Context, id, challenge, value string, options ConnectOptions) error {
	return f(ctx, id, challenge, value, options)
}

const (
	ChallengeCodeChallenge = 1
	ChallengeCodeResponse  = 2
	ChallengeCodeSuccess   = 3
	ChallengeCodeFail      = 4
)

type ChallengeData struct {
	Code       int
	Identifier string
	Data       string
}

func CalcChallege(challege, token string) string {
	encoded := md5.Sum([]byte(challege + token))
	return hex.EncodeToString(encoded[:])
}

func AuthDevice(ctx context.Context, auth Authenticator, id string, token string, dev Device, options ConnectOptions) (Interface, error) {
	pkt := &Packet{}
	challege := &ChallengeData{}
	send := func(code int, data string) error {
		klog.V(3).Infof("send auth,identifier %s,code %d,data %s", id, code, data)
		challege.Code, challege.Identifier, challege.Data = code, id, data
		return dev.Send(PacketEncode(pkt, PacketKindAuth, id, pkt.Src, challege))
	}
	recv := func(code int) error {
		if err := dev.Recv(pkt); err != nil {
			return err
		}
		if pkt.Kind != PacketKindAuth {
			return fmt.Errorf("invalid packet kind")
		}
		challege = PacketDecode(*pkt, challege)
		klog.V(3).Infof("recv challenge identifier %s,code %d,data %s", challege.Identifier, challege.Code, challege.Data)
		if challege.Code != code {
			if code == ChallengeCodeFail {
				return fmt.Errorf("authentication failed: %s", challege.Data)
			}
			return fmt.Errorf("invalid challenge code %d, data %s", challege.Code, challege.Data)
		}
		return nil
	}
	// challenge
	rand := RandHex(16)
	if err := send(ChallengeCodeChallenge, rand); err != nil {
		return nil, err
	}
	// wait for challenge
	if err := recv(ChallengeCodeChallenge); err != nil {
		return nil, err
	}
	// response
	encoded := CalcChallege(challege.Data, token)
	if err := send(ChallengeCodeResponse, encoded); err != nil {
		return nil, err
	}
	// wait for response
	if err := recv(ChallengeCodeResponse); err != nil {
		return nil, err
	}
	// verify
	if auth != nil {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := auth.Authentication(ctx, challege.Identifier, rand, challege.Data, options); err != nil {
			_ = send(ChallengeCodeFail, fmt.Sprintf("authentication failed: %s", err.Error()))
			return nil, err
		}
	}
	if err := send(ChallengeCodeSuccess, ""); err != nil {
		return nil, err
	}
	// wait for verified
	if err := recv(ChallengeCodeSuccess); err != nil {
		return nil, err
	}
	return &AuthInterface{Device: dev, addr: challege.Identifier}, nil
}

type AuthInterface struct {
	Device
	addr string
}

func (d *AuthInterface) Addr() string {
	return d.addr
}

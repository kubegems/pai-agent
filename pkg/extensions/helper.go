package extensions

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

func JSONPost(cli *http.Client, ctx context.Context, dest, name string, data any) error {
	json, err := json.Marshal(data)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("https://%s/%s", dest, name)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(json))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("report failed: %s", resp.Status)
	}
	return nil
}

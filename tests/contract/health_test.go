package contract

import (
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
)

func TestHealth(t *testing.T) {
	for _, port := range healthPorts {
		t.Run(strconv.Itoa(port), func(t *testing.T) {
			resp, err := http.Get("http://127.0.0.1:" + strconv.Itoa(port) + "/health")
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("GET /health on %d returned %d: %s", port, resp.StatusCode, body)
			}
			if !strings.Contains(string(body), "healthy") {
				t.Fatalf("GET /health on %d body = %s", port, body)
			}
		})
	}
}

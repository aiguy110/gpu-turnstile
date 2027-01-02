package vast

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/rental"
)

func TestAccount(t *testing.T) {
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		body, _ := io.ReadAll(r.Body)
		asked = append(asked, r.Method+" "+r.URL.Path)
		switch r.Method + " " + r.URL.Path {
		case "POST /api/v0/bundles/":
			io.WriteString(w, `{"offers":[{"id":7,"gpu_name":"RTX 3090","gpu_ram":24576,"dph_total":0.2,"geolocation":"US","driver_version":"580.1","compute_cap":860}]}`)
		case "PUT /api/v0/asks/7/":
			var req map[string]any
			json.Unmarshal(body, &req)
			if req["runtype"] != "args" || req["onstart"] != "turnstile" || req["label"] != "l" {
				t.Errorf("order = %s", body)
			}
			io.WriteString(w, `{"success":true,"new_contract":99}`)
		case "PUT /api/v0/asks/8/":
			io.WriteString(w, `{"success":false,"msg":"no_such_ask"}`)
		case "PUT /api/v0/asks/9/":
			w.WriteHeader(http.StatusBadGateway)
		case "GET /api/v1/instances/":
			if r.URL.Query().Get("after_token") == "" {
				io.WriteString(w, `{"instances":[{"id":1,"label":"a","actual_status":"running"}],"next_token":"n"}`)
				return
			}
			io.WriteString(w, `{"instances":[{"id":2,"label":null,"actual_status":"exited","status_msg":"boom\n"}],"next_token":null}`)
		case "GET /api/v0/charges/":
			if r.URL.Query().Get("after_token") == "" {
				io.WriteString(w, `{"results":[{"source":"instance-1","amount":0.25},{"source":"volume-2","amount":9}],"next_token":"n"}`)
				return
			}
			io.WriteString(w, `{"results":[{"source":"instance-1","amount":0.5}],"next_token":null}`)
		case "DELETE /api/v0/instances/1/":
			io.WriteString(w, `{"success":true}`)
		case "DELETE /api/v0/instances/2/":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()
	a := &Account{base: srv.URL, key: "key"}
	ctx := t.Context()

	offers, err := a.Offers(ctx, rental.Want{VRAMMB: 1000, MaxPricePerHour: 1})
	want := rental.Offer{ID: "7", GPU: "RTX 3090", VRAMMB: 24576, PricePerHour: 0.2, Location: "US", Driver: "580.1", Compute: 8.6}
	if err != nil || len(offers) != 1 || offers[0] != want {
		t.Errorf("offers = %+v, %v", offers, err)
	}
	if id, err := a.Create(ctx, rental.Launch{Offer: "7", Label: "l", Entrypoint: "turnstile"}); id != "99" || err != nil {
		t.Errorf("create = %q, %v", id, err)
	}
	if _, err := a.Create(ctx, rental.Launch{Offer: "8"}); !errors.Is(err, rental.ErrRefused) {
		t.Errorf("refused order = %v", err)
	}
	// Anything may have come of this one.
	if _, err := a.Create(ctx, rental.Launch{Offer: "9"}); err == nil || errors.Is(err, rental.ErrRefused) {
		t.Errorf("failed order = %v", err)
	}
	machines, err := a.List(ctx)
	if err != nil || len(machines) != 2 || machines[0] != (rental.Machine{ID: "1", Label: "a"}) ||
		machines[1] != (rental.Machine{ID: "2", Message: "boom", Stopped: true}) {
		t.Errorf("machines = %+v, %v", machines, err)
	}
	billed, err := a.Charges(ctx, time.Now())
	if err != nil || len(billed) != 1 || billed["1"] != 0.75 {
		t.Errorf("charges = %v, %v", billed, err)
	}
	for _, id := range []string{"1", "2"} {
		if err := a.Destroy(ctx, id); err != nil {
			t.Errorf("destroy %s: %v", id, err)
		}
	}
	if err := a.Destroy(ctx, "3"); err == nil {
		t.Errorf("destroy that failed was taken as done; asked %v", asked)
	}
}

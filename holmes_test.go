package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestHolmesThread(t *testing.T) {
	for _, mode := range []string{"command", "button"} {
		t.Run(mode, func(t *testing.T) { checkHolmesThread(t, mode) })
	}
}
func checkHolmesThread(t *testing.T, mode string) {
	addr := os.Getenv("TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("requires disposable Valkey cluster")
	}
	db := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}, Username: os.Getenv("TEST_VALKEY_USER"), Password: os.Getenv("TEST_VALKEY_PASSWORD"), Protocol: 2, DisableIdentity: true})
	defer db.Close()
	started := make(chan struct{})
	acknowledged := make(chan struct{}, 1)
	var gateway http.Handler
	var accessKey string
	posted := make(chan int64, 2)
	buttons := make(chan directive, 1)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/query":
			if q := r.FormValue("query"); !strings.Contains(q, `kubernetes.pod_namespace:="sample-dev"`) || !strings.Contains(q, `kubernetes.pod_name:="pod1"`) || r.Header.Get("AccountID") != "1" || r.Header.Get("ProjectID") != "0" {
				t.Error("incorrect tenant or scope", q)
			}
			fmt.Fprint(w, `{"total":"20","errors":"2","warnings":"1"}`)
		case "/select/9/prometheus/api/v1/query_range":
			if r.FormValue("extra_filters[]") != `{cluster="one",namespace="sample-dev"}` || r.FormValue("query") != "up" {
				t.Error("incorrect metric scope")
			}
			fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
		case "/api/chat":
			if len(acknowledged) != 1 {
				t.Error("analysis started before its acknowledgement")
			}
			accessKey = r.Header.Get("X-Holmes-Query-Key")
			query := httptest.NewRequest("POST", "/v1/observability/metrics", strings.NewReader(`{"query":"up"}`))
			query.Header.Set("X-Holmes-Query-Key", accessKey)
			rec := httptest.NewRecorder()
			gateway.ServeHTTP(rec, query)
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "matrix") {
				t.Error("query not routed", rec.Code, rec.Body.String())
			}
			if r.Header.Get("X-Holmes-Namespace") != "sample-dev" {
				t.Error("missing investigation namespace")
			}
			if _, err := time.Parse(time.RFC3339, r.Header.Get("X-Holmes-Observed")); err != nil {
				t.Error("missing investigation time", err)
			}
			close(started)
			var req struct{ Ask string }
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
			}
			var e incidentEvidence
			if err := json.Unmarshal([]byte(req.Ask), &e); err != nil || e.Alert != "NewUnconfiguredRule" || !strings.HasPrefix(e.Description, "CPU is high") || e.Logs == nil || e.Logs.Errors != 2 || len(e.Graphs) != 1 || e.Graphs[0].Max != 1 || strings.Contains(req.Ask, "PRIVATE") {
				t.Error("unexpected evidence", req.Ask)
			}
			fmt.Fprint(w, `{"analysis":"Проверить метрику"}`)
		case "/bot/v1/self/get":
			fmt.Fprint(w, `{"ok": true}`)
		case "/bot/v1/messages/getUpdates/":
			if r.Method != http.MethodGet || r.URL.Query().Get("offset") != "0" || r.Header.Get("Authorization") != "OAuth x" {
				t.Error("unexpected poll request")
			}
			if mode == "button" {
				press := <-buttons
				body, _ := json.Marshal(press)
				fmt.Fprintf(w, `{"updates":[{"update_id":%d,"timestamp":%d,"chat":{"id":"1/0/test"},"bot_request":{"server_action":%s}}]}`, time.Now().UnixNano(), time.Now().Unix(), body)
			} else {
				fmt.Fprintf(w, `{"updates":[{"update_id":%d,"timestamp":%d,"text":"/issuedebug","chat":{"id":"101/0/test_20"}}]}`, time.Now().UnixNano(), time.Now().Unix())
			}
		case "/bot/v1/messages/sendGallery/":
			if r.FormValue("suggest_buttons") != "" {
				t.Error("button row in PNG upload")
			}
			fmt.Fprint(w, `{"ok":true,"message_id":20,"images":[{"file_id":"f","width":10,"height":10}]}`)
		case "/bot/v1/messages/shareGallery/":
			var edit struct {
				ID       int64           `json:"message_id"`
				Keyboard json.RawMessage `json:"suggest_buttons"`
				Images   []galleryImage
			}
			if err := json.NewDecoder(r.Body).Decode(&edit); err != nil || edit.ID != 20 || len(edit.Images) != 1 || edit.Images[0].FileID != "f" {
				t.Error("invalid gallery edit", err)
			}
			if mode == "button" {
				var keyboard struct{ Buttons [][]cardButton }
				if err := json.Unmarshal(edit.Keyboard, &keyboard); err != nil || len(keyboard.Buttons) != 1 || len(keyboard.Buttons[0]) != 3 {
					t.Error("missing button row", err)
					buttons <- directive{}
				} else {
					row := keyboard.Buttons[0]
					if row[0].Directives[0].URI != "https://example.invalid/graph" || row[1].Directives[0].URI != "https://example.invalid/logs" || row[2].Title != "ИИ Анализ" || row[2].Directives[0].Type != "server_action" {
						t.Error("unexpected button row", row)
					}
					buttons <- row[2].Directives[0]
				}
			}
			fmt.Fprint(w, `{"ok":true,"message_id":20,"images":[{"file_id":"f","width":10,"height":10}]}`)
		case "/bot/v1/messages/sendText/":
			var v struct {
				Thread int64 `json:"thread_id"`
				Text   string
			}
			json.NewDecoder(r.Body).Decode(&v)
			if v.Thread != 20 {
				t.Error("unexpected reply thread", v.Thread)
			}
			if v.Text == analysisAcknowledgement {
				select {
				case acknowledged <- struct{}{}:
				default:
					t.Error("duplicate acknowledgement")
				}
				fmt.Fprint(w, `{"ok":true,"message_id":21}`)
				return
			}
			if v.Text != "Проверить метрику" {
				t.Error(v.Text)
			}
			posted <- v.Thread
			fmt.Fprint(w, `{"ok":true,"message_id":22}`)
		case "/bot/v1/messages/sendReaction/":
			fmt.Fprint(w, `{"ok":true}`)
		default:
			t.Error(r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	cfg := summarySettings{Profiles: map[string]summaryProfile{"sample-dev": {Cluster: "one", Namespace: "sample-dev", Route: "dev"}}, Signals: map[string]signalSpec{"CPU": {Series: "CPU", Worst: "max"}}}
	sources := map[string]projectSource{"sample-dev": {
		Cluster: "one", Namespace: "sample-dev", Route: "dev",
		Metrics: metricsSource{URL: backend.URL + "/select/9/prometheus"},
		Logs:    logSource{URL: backend.URL, AccountID: "1", ProjectID: "0"},
	}}
	h, err := newHolmes(holmesConfig{Enabled: true, Endpoint: backend.URL}, cfg, sources)
	if err != nil {
		t.Fatal(err)
	}
	s := service{holmes: h, sources: sources, summary: cfg, db: db, bot: bot{backend.URL, "x", backend.Client()}}
	gateway = handler(&s, map[string]string{"dev": "chat"}, "fixture")
	f := sample(t)
	f.Fingerprint = fmt.Sprint(time.Now().UnixNano())
	f.Description = "CPU is high"
	f.Subject.Annotations = map[string]string{"internal": "PRIVATE"}
	if mode == "button" {
		f.Subject.Annotations["dashboard_graph_url"] = "https://example.invalid/graph"
		f.Subject.Annotations["dashboard_logs_url"] = "https://example.invalid/logs"
		f.Enrichments[0].Blocks[0].Text = "<https://example.invalid/graph|📈 График> · <https://example.invalid/logs|📋 Логи>"
	}
	f.Subject.Namespace = "sample-dev"
	f.Subject.Labels = map[string]string{"alertname": "NewUnconfiguredRule", "cluster": "one", "namespace": "sample-dev", "observability_profile": "sample-dev", "pod": "pod1"}
	f.Enrichments[0].Blocks[0].Graph.Data.Series[0].Metric = map[string]string{"job": "CPU"}
	ctx := context.Background()
	routes := map[string]string{"dev": "1/0/test", "other": "1/0/other"}
	if err = s.deliver(ctx, routes["dev"], "dev", f, time.Now()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
		t.Fatal("firing must not start an investigation")
	default:
	}
	updates, err := s.bot.updates(ctx, 0)
	if err != nil || len(updates) != 1 {
		t.Fatal(updates, err)
	}
	update := updates[0]
	other := update
	other.Chat.ID = "101/0/other_20"
	if err = s.handleCommand(ctx, routes, other, time.Now()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
		t.Fatal("command from an unconfigured chat was accepted")
	default:
	}
	for range 2 {
		if err = s.handleCommand(ctx, routes, update, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case id := <-posted:
		if id != 20 {
			t.Fatal("wrong thread", id)
		}
	default:
		t.Fatal("no analysis")
	}
	if len(posted) != 0 {
		t.Fatal("duplicate analysis")
	}
}

func TestAllProfileAlerts(t *testing.T) {
	cfg := summarySettings{Profiles: map[string]summaryProfile{"demo-dev": {Route: "dev", Cluster: "one", Namespace: "demo-dev"}}}
	h := &holmesWorker{config: holmesConfig{Profiles: map[string]logSource{"demo-dev": {}}, ContextLabels: []string{"market_id", "source_id", "deployment", "reason", "job"}}}
	s := service{holmes: h, summary: cfg}
	f := sample(t)
	f.Title = "No quotes"
	f.Description = "Quotes are missing. See https://example.invalid/private"
	f.Severity = "HIGH"
	f.Subject.Namespace = "demo-dev"
	f.Subject.Labels = map[string]string{"cluster": "one", "namespace": "demo-dev", "observability_profile": "demo-dev", "alertname": "FutureQuoteRule", "market_id": "X_Y", "private_label": "PRIVATE"}
	f.Enrichments = nil
	collect := func() incidentEvidence {
		t.Helper()
		incident, ok := s.captureIncident("dev", f, time.Now())
		if !ok {
			t.Fatal("expected investigation context")
		}
		return incident.Evidence
	}
	e := collect()
	if e.Alert != "FutureQuoteRule" || e.Title != "No quotes" || e.Description != "Quotes are missing. See [URL]" || e.Severity != "HIGH" || e.Labels["market_id"] != "X_Y" || len(e.Labels) != 1 || len(e.Graphs) != 0 {
		t.Fatal(e)
	}

	f.Enrichments = sample(t).Enrichments
	g := f.Enrichments[0].Blocks[0].Graph
	signal := g.Data.Series[0]
	signal.Metric = map[string]string{"market_id": "X_Y", "__name__": "quotes", "job": "oracle", "private_label": "PRIVATE"}
	foreign := signal
	foreign.Metric = map[string]string{"market_id": "another"}
	g.Data.Series = nil
	g.Data.Series = append(g.Data.Series, foreign)
	for i := 0; i < 9; i++ {
		g.Data.Series = append(g.Data.Series, signal)
	}
	e = collect()
	if len(e.Graphs) != 8 || !e.GraphsTruncated || e.Graphs[0].Name != "quotes" || e.Graphs[0].Labels["job"] != "oracle" || e.Graphs[0].Labels["market_id"] != "X_Y" {
		t.Fatal(e)
	}
	payload, _ := json.Marshal(e)
	if strings.Contains(string(payload), "PRIVATE") {
		t.Fatal("unexpected label in evidence")
	}
	f.Subject.Labels["namespace"] = "demo-prod"
	if _, ok := s.captureIncident("dev", f, time.Now()); ok {
		t.Fatal("mismatched namespace accepted")
	}
}

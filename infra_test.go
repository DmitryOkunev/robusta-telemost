package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInfrastructureActions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "profiles.yaml")
	if err := os.WriteFile(path, []byte(`profiles:
  infra:
    route: ops
    cluster: one
    infrastructure: {grafana: https://grafana.example, orgId: 2, metricsUid: vm, logsUid: vl}
    metrics: {url: http://metrics}
    logs: {url: http://logs}
`), 0600); err != nil {
		t.Fatal(err)
	}
	var s service
	var err error
	s.sources, err = loadSources(path, nil, &s.summary)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.summary.validate(map[string]string{"ops": "chat"}); err != nil {
		t.Fatal(err)
	}
	s.holmes, err = newHolmes(holmesConfig{Enabled: true, Endpoint: "http://holmes"}, s.summary, s.sources)
	if err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"monitoring", "kube-system", ""} {
		f := sample(t)
		f.Subject.Namespace = ns
		l := map[string]string{"observability_profile": "infra", "cluster": "one", "alertname": "HighLoad"}
		filter := `cluster:="one"`
		selector := `alertname="HighLoad",cluster="one"`
		if ns != "" {
			l["namespace"] = ns
			l["pod"] = "pod-1"
			filter += ` kubernetes.pod_namespace:="` + ns + `" kubernetes.pod_name:="pod-1"`
			selector += `,namespace="` + ns + `"`
		}
		f.Subject.Labels = l
		at := time.Now()
		ev, ok := s.captureIncident("ops", f, at)
		if !ok || ev.Evidence.Namespace != ns {
			t.Fatal(ev)
		}
		raw, _ := compactKeyboard(s.navigation("ops", f, at), "incident", ok)
		var k struct{ Buttons []cardButton }
		if json.Unmarshal(raw, &k) != nil || len(k.Buttons) != 3 || k.Buttons[0].Title != "График" || k.Buttons[1].Title != "Логи" || k.Buttons[2].Title != "ИИ" {
			t.Fatal(string(raw))
		}
		for idx, want := range []string{"ALERTS{" + selector + "}", filter} {
			u, err := url.Parse(k.Buttons[idx].Directives[0].URI)
			if err != nil || u.Host != "grafana.example" || u.Query().Get("orgId") != "2" {
				t.Fatal(u, err)
			}
			var panes map[string]struct {
				Datasource string
				Queries    []struct{ Expr string }
			}
			if json.Unmarshal([]byte(u.Query().Get("panes")), &panes) != nil || panes["a"].Datasource != []string{"vm", "vl"}[idx] || panes["a"].Queries[0].Expr != want {
				t.Fatal(panes)
			}
		}
		f.Subject.Annotations = map[string]string{"dashboard_logs_url": "https://logs.example"}
		f.Enrichments[0].Blocks[0].Graph.Metadata.Query = "sum(up)"
		a := s.navigation("ops", f, at).Subject.Annotations
		if a["dashboard_logs_url"] != "https://logs.example" || a["dashboard_graph_url"] != s.sources["infra"].Infrastructure.explore("vm", "prometheus", "sum(up)", at) {
			t.Fatal(a)
		}
		if _, ok := s.captureIncident("other", f, at); ok {
			t.Fatal("wrong route")
		}
		l["cluster"] = "two"
		if _, ok := s.captureIncident("ops", f, at); ok {
			t.Fatal("wrong cluster")
		}
		l["cluster"] = "one"
		l["namespace"] = "foreign"
		if _, ok := s.captureIncident("ops", f, at); ok {
			t.Fatal("namespace mismatch")
		}
		f.Subject.Namespace = "*"
		l["namespace"] = "*"
		if _, ok := s.captureIncident("ops", f, at); ok {
			t.Fatal("invalid namespace")
		}
	}
}

func TestClusterAlertUsesOnlyProvidedEvidence(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/chat":
			if r.Header.Get("X-Holmes-Query-Key") != "" {
				t.Error("unexpected query credential")
			}
			fmt.Fprint(w, `{"analysis":"check the node"}`)
		case "/bot/v1/messages/sendText/":
			fmt.Fprint(w, `{"ok":true,"message_id":19}`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	src := projectSource{Infrastructure: &infrastructure{}, Logs: logSource{URL: backend.URL}}
	s := service{sources: map[string]projectSource{"infra": src}, bot: bot{backend.URL, "x", backend.Client()},
		holmes: &holmesWorker{config: holmesConfig{Endpoint: backend.URL}, client: backend.Client()}}
	result, err := s.investigate(t.Context(), investigation{profile: "infra", source: src.Logs, chat: "test", parent: 1, evidence: incidentEvidence{Cluster: "one", Alert: "NodeDown"}})
	if err != nil || result != "posted" {
		t.Fatal(result, err)
	}
}

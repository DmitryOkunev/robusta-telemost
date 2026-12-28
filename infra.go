package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/url"
	"regexp"
	"strconv"
	"time"
)

// An infrastructure route handles multiple namespaces. Only namespaces
// present on the original alert can be used for backend requests.
type infrastructure struct {
	Grafana    string
	OrgID      int    `yaml:"orgId"`
	MetricsUID string `yaml:"metricsUid"`
	LogsUID    string `yaml:"logsUid"`
}

var namespaceName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

func (s *service) matchesScope(name, route, cluster, ns string) bool {
	p, ok := s.summary.Profiles[name]
	if !ok || p.Route != route || p.Cluster != cluster {
		return false
	}
	if s.sources[name].Infrastructure != nil {
		return ns == "" || namespaceName.MatchString(ns)
	}
	return ns == p.Namespace
}

func (i infrastructure) explore(uid, kind, expr string, at time.Time) string {
	pane := map[string]any{
		"datasource": uid,
		"queries": []any{map[string]any{
			"refId": "A", "datasource": map[string]string{"uid": uid, "type": kind},
			"expr": expr, "queryType": "range", "range": true, "instant": false,
		}},
		"range": map[string]string{"from": strconv.FormatInt(at.Add(-time.Hour).UnixMilli(), 10), "to": strconv.FormatInt(at.UnixMilli(), 10)},
	}
	data, _ := json.Marshal(map[string]any{"a": pane})
	return fmt.Sprintf("%s/explore?schemaVersion=1&orgId=%d&panes=%s", i.Grafana, i.OrgID, url.QueryEscape(string(data)))
}

func (s *service) navigation(route string, f finding, at time.Time) finding {
	l := f.Subject.Labels
	name, cluster, ns := l["observability_profile"], l["cluster"], l["namespace"]
	i := s.sources[name].Infrastructure
	if i == nil || l["alertname"] == "" || f.Subject.Namespace != ns || !s.matchesScope(name, route, cluster, ns) {
		return f
	}
	// Keep rule-specific dashboard links when supplied.
	a := maps.Clone(f.Subject.Annotations)
	if a == nil {
		a = map[string]string{}
	}
	if a["dashboard_graph_url"] == "" {
		selector := "alertname=" + strconv.Quote(l["alertname"]) + ",cluster=" + strconv.Quote(cluster)
		if ns != "" {
			selector += ",namespace=" + strconv.Quote(ns)
		}
		expr := "ALERTS{" + selector + "}"
	blocks:
		for _, e := range f.Enrichments {
			for _, b := range e.Blocks {
				if !b.Hidden && b.Graph != nil && b.Graph.Metadata.Query != "" {
					expr = b.Graph.Metadata.Query
					break blocks
				}
			}
		}
		a["dashboard_graph_url"] = i.explore(i.MetricsUID, "prometheus", expr, at)
	}
	if a["dashboard_logs_url"] == "" {
		filter := "cluster:=" + strconv.Quote(cluster)
		if ns != "" {
			filter += " kubernetes.pod_namespace:=" + strconv.Quote(ns)
		}
		if pod := l["pod"]; pod != "" {
			filter += " kubernetes.pod_name:=" + strconv.Quote(pod)
		}
		a["dashboard_logs_url"] = i.explore(i.LogsUID, "victoriametrics-logs-datasource", filter, at)
	}
	f.Subject.Annotations = a
	return f
}

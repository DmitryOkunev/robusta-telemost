package main

import (
	"encoding/json"
	"net/url"
	"strings"
)

const analyzeAction = "analyze_incident"

type analysisPayload struct {
	Incident string `json:"incident"`
}

type directive struct {
	Type    string           `json:"type"`
	URI     string           `json:"uri,omitempty"`
	Name    string           `json:"name,omitempty"`
	Payload *analysisPayload `json:"payload,omitempty"`
}
type cardButton struct {
	Title      string      `json:"title"`
	Directives []directive `json:"directives"`
}

func safeButtonURL(raw string) bool {
	u, err := url.ParseRequestURI(raw)
	return err == nil && u.Hostname() != "" && (u.Scheme == "http" || u.Scheme == "https") && u.User == nil
}

func compactKeyboard(f finding, incident string, analysis bool) (json.RawMessage, []string) {
	var buttons []cardButton
	var links []string
	for _, link := range []struct{ title, label, url string }{
		{"График", "📈 График", f.Subject.Annotations["dashboard_graph_url"]},
		{"Логи", "📋 Логи", f.Subject.Annotations["dashboard_logs_url"]},
	} {
		if safeButtonURL(link.url) {
			buttons = append(buttons, cardButton{link.title, []directive{{Type: "open_uri", URI: link.url}}})
			links = append(links, "["+link.label+"]("+link.url+")")
		}
	}
	if analysis {
		buttons = append(buttons, cardButton{"ИИ", []directive{{Type: "server_action", Name: analyzeAction, Payload: &analysisPayload{Incident: incident}}}})
	}
	if runbook := strings.TrimSpace(f.Subject.Labels["runbook"]); safeButtonURL(runbook) {
		buttons = append(buttons, cardButton{"Ранбук", []directive{{Type: "open_uri", URI: runbook}}})
		links = append(links, "[Ранбук]("+runbook+")")
	}
	if len(buttons) == 0 {
		return nil, nil
	}
	b, _ := json.Marshal(map[string]any{"layout": "false", "persist": true, "buttons": buttons})
	return b, links
}

// Only promote navigation links already present in the caption. Preserve any
// other playbook text and URLs unchanged.
func analysisKeyboard(f finding, caption, incident string) (string, json.RawMessage) {
	buttons := []cardButton{}
	graph, logs := f.Subject.Annotations["dashboard_graph_url"], f.Subject.Annotations["dashboard_logs_url"]
	line := "[📈 График](" + graph + ") · [📋 Логи](" + logs + ")"
	safe := func(raw string) bool {
		u, e := url.Parse(raw)
		return e == nil && u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") && u.User == nil
	}
	lines := strings.Split(caption, "\n")
	for i, v := range lines {
		if v == line && safe(graph) && safe(logs) {
			buttons = append(buttons, cardButton{"📈 График", []directive{{Type: "open_uri", URI: graph}}}, cardButton{"📋 Логи", []directive{{Type: "open_uri", URI: logs}}})
			caption = strings.Join(append(lines[:i], lines[i+1:]...), "\n")
			break
		}
	}
	buttons = append(buttons, cardButton{"ИИ Анализ", []directive{{Type: "server_action", Name: analyzeAction, Payload: &analysisPayload{Incident: incident}}}})
	b, _ := json.Marshal(map[string]any{"layout": "true", "persist": true, "buttons": [][]cardButton{buttons}})
	return caption, b
}

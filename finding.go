package main

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
)

type finding struct {
	Title, Description, Severity, Fingerprint, Source string
	StartsAt                                          time.Time `json:"starts_at"`
	EndsAt                                            time.Time `json:"ends_at"`
	Subject                                           struct {
		Annotations map[string]string
		Namespace   string
		Labels      map[string]string
	}
	Links       []struct{ Name, URL string }
	Enrichments []struct {
		Blocks []struct {
			Hidden bool
			Text   string
			Graph  *graphData `json:"graph_data"`
		}
	}
}

type graphData struct {
	Name     string `json:"graph_name"`
	Metadata struct {
		Query string `json:"query"`
	} `json:"metadata"`
	Data struct {
		Series []struct {
			Metric     map[string]string
			Timestamps []float64
			Values     []string
		} `json:"series_list_result"`
	}
}

var robustaLink = regexp.MustCompile(`<(https?://[^|>\s]+)\|([^>]+)>`)

func (f finding) resolved() bool { return strings.HasPrefix(f.Title, "[RESOLVED] ") }

// Profiles use <project>-<environment>; project names may contain hyphens.
func projectHeading(profile string, labels map[string]string) string {
	if label := labels[profile]; label != "" {
		return label
	}
	split := strings.LastIndexByte(profile, '-')
	if split <= 0 || split == len(profile)-1 {
		return ""
	}
	label := labels[profile[:split]]
	if label == "" {
		return ""
	}
	return label + " " + strings.ToUpper(profile[split+1:])
}

func (f finding) heading(resolved bool, labels map[string]string) string {
	status := "🔥 firing"
	if resolved {
		status = "✅ resolved"
	}
	if project := projectHeading(f.Subject.Labels["observability_profile"], labels); project != "" {
		status = project + " · " + status
	}
	return status + " · " + f.Severity
}

func (f finding) hasEndTime() bool {
	return !f.EndsAt.IsZero() && !f.EndsAt.Before(f.StartsAt)
}

func (f finding) title() string {
	return strings.TrimPrefix(f.Title, "[RESOLVED] ")
}

func (f finding) header(resolved bool, labels map[string]string) string {
	first := strings.Join(strings.Fields(f.heading(resolved, labels)), " ")
	second := strings.Join(strings.Fields(f.title()), " ")
	return limitMessage(first + "\n**" + second + "**")
}

func (f finding) message(resolved bool, labels map[string]string) string {
	return fmt.Sprintf("%s · **%s**", f.heading(resolved, labels), f.title()) + "\n" + f.details()
}

func (f finding) details() string {
	var lines []string
	if f.Subject.Namespace != "" {
		lines = append(lines, "Namespace: "+f.Subject.Namespace)
	}
	if f.Description != "" {
		lines = append(lines, f.Description)
	}
	for _, link := range f.Links {
		if strings.HasPrefix(link.URL, "https://") || strings.HasPrefix(link.URL, "http://") {
			lines = append(lines, "["+link.Name+"]("+link.URL+")")
		}
	}
	for _, enrichment := range f.Enrichments {
		for _, block := range enrichment.Blocks {
			if !block.Hidden && block.Text != "" {
				lines = append(lines, block.Text)
			}
		}
	}
	return robustaLink.ReplaceAllString(strings.Join(lines, "\n"), "[$2]($1)")
}
func limitMessage(s string) string {
	text := []rune(s)
	if len(text) > 4096 {
		return string(text[:4095]) + "…"
	}
	return string(text)
}

func (f finding) graphs() ([][]byte, error) {
	var result [][]byte
	for _, e := range f.Enrichments {
		for _, b := range e.Blocks {
			if b.Hidden || b.Graph == nil {
				continue
			}
			if len(result) >= 8 {
				return nil, errors.New("too many graphs")
			}
			img, err := b.Graph.png(strings.TrimPrefix(f.Title, "[RESOLVED] "))
			if err != nil {
				return nil, err
			}
			if img != nil {
				result = append(result, img)
			}
		}
	}
	return result, nil
}

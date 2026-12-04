package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func sample(t *testing.T) finding {
	t.Helper()
	path := setting("TEST_FINDING_FILE", "testdata/firing.json")
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var f finding
	if err = json.Unmarshal(body, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

func TestWebhookGraph(t *testing.T) {
	f := sample(t)
	images, err := f.graphs()
	if err != nil || len(images) != 1 {
		t.Fatalf("graphs %d: %v", len(images), err)
	}
	if _, err := png.Decode(bytes.NewReader(images[0])); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.message(false, nil), "](https://") {
		t.Fatal("missing markdown link")
	}
}

func TestRejectUnroutedFinding(t *testing.T) {
	h := handler(&service{}, map[string]string{"dev": "chat-a"}, "test")
	for _, tc := range []struct {
		path, key string
		code      int
	}{{"dev", "wrong", 401}, {"missing", "test", 404}, {"dev", "test", 422}} {
		req := httptest.NewRequest("POST", "/v1/findings/"+tc.path, strings.NewReader(`{"title":"uncategorized"}`))
		req.Header.Set("Authorization", "Bearer "+tc.key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.code {
			t.Fatal(w.Code)
		}
	}
}

func TestThreadLifecycle(t *testing.T) {
	addr := os.Getenv("TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("set TEST_VALKEY_ADDR to a disposable Valkey cluster")
	}
	const parent = int64(9007199254740993)
	var mu sync.Mutex
	var calls []string
	failDetails := true
	failGalleryEdit := true
	failReaction := true
	failEdit := true
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "OAuth fixture" {
			t.Error("bot auth")
		}
		switch r.URL.Path {
		case "/bot/v1/messages/sendText/":
			var msg struct {
				Chat     string `json:"chat_id"`
				Parent   int64  `json:"message_id"`
				Thread   int64  `json:"thread_id"`
				Text     string
				Keyboard json.RawMessage `json:"suggest_buttons"`
			}
			if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
				t.Error(err)
			}
			if len(msg.Keyboard) != 0 {
				t.Errorf("unexpected buttons outside the first reply: %s", msg.Keyboard)
			}
			switch {
			case msg.Parent == parent:
				if msg.Thread != 0 || !strings.HasPrefix(msg.Text, "💼 Example Desk TEST · ✅ resolved · ") || strings.Count(msg.Text, "\n") != 3 || !strings.HasSuffix(msg.Text, "\nНачало: 02.01.2026 06:00:00 UTC+03:00\nОкончание: 02.01.2026 06:17:00 UTC+03:00") {
					t.Errorf("unexpected resolved header: %q", msg.Text)
				}
				if failEdit {
					failEdit = false
					http.Error(w, `{"ok":false}`, 503)
					return
				}
				calls = append(calls, msg.Chat+":edit")
			case msg.Thread == parent:
				if !strings.Contains(msg.Text, "Длительность: 17 мин 0 с") || strings.Contains(msg.Text, "Начало:") || strings.Contains(msg.Text, "Окончание:") {
					t.Errorf("missing resolution summary: %q", msg.Text)
				}
				calls = append(calls, msg.Chat+":resolved")
			default:
				if msg.Thread != 0 || msg.Parent != 0 || !strings.HasPrefix(msg.Text, "💼 Example Desk TEST · 🔥 firing · ") || strings.Count(msg.Text, "\n") != 2 || !strings.HasSuffix(msg.Text, "\nНачало: 02.01.2026 06:00:00 UTC+03:00") {
					t.Errorf("unexpected firing header: %q", msg.Text)
				}
				calls = append(calls, msg.Chat+":header")
			}
			fmt.Fprintf(w, `{"ok":true,"message_id":%d}`, parent)
		case "/bot/v1/messages/sendGallery/":
			if err := r.ParseMultipartForm(4 << 20); err != nil {
				t.Error(err)
				return
			}
			file, _, err := r.FormFile("images")
			if err != nil {
				t.Error(err)
				return
			}
			defer file.Close()
			if _, err = png.Decode(file); err != nil {
				t.Error(err)
			}
			if r.FormValue("thread_id") != strconv.FormatInt(parent, 10) || !strings.Contains(r.FormValue("text"), "Deployment logs") {
				t.Errorf("graph and details must be sent to the original thread: %q", r.FormValue("text"))
			}
			if r.FormValue("suggest_buttons") != "" || !strings.Contains(r.FormValue("text"), "[Ранбук](https://runbook.example/guide)") {
				t.Error("initial gallery must carry fallback links in the caption")
			}
			if failDetails {
				failDetails = false
				w.WriteHeader(429)
				fmt.Fprint(w, `{"ok":false}`)
				return
			}
			calls = append(calls, r.FormValue("chat_id")+":details")
			fmt.Fprint(w, `{"ok":true,"message_id":67890,"images":[{"file_id":"fixture-graph","width":1120,"height":480}]}`)
		case "/bot/v1/messages/shareGallery/":
			var msg struct {
				Chat     string `json:"chat_id"`
				ID       int64  `json:"message_id"`
				Thread   int64  `json:"thread_id"`
				Text     string
				Images   []galleryImage
				Keyboard struct {
					Layout  string
					Buttons []cardButton
				} `json:"suggest_buttons"`
			}
			if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
				t.Error(err)
			}
			if msg.Thread != parent || msg.ID != 67890 || len(msg.Images) != 1 || msg.Images[0].FileID != "fixture-graph" ||
				strings.Contains(msg.Text, "https://runbook.example/guide") {
				t.Errorf("gallery edit must target the first reply and retain its image: %+v", msg)
			}
			if msg.Keyboard.Layout != "false" || len(msg.Keyboard.Buttons) != 1 {
				t.Errorf("unexpected thread keyboard: %+v", msg.Keyboard)
			} else if button := msg.Keyboard.Buttons[0]; button.Title != "Ранбук" || len(button.Directives) != 1 || button.Directives[0].URI != "https://runbook.example/guide" {
				t.Errorf("unexpected runbook button: %+v", button)
			}
			if failGalleryEdit {
				failGalleryEdit = false
				http.Error(w, `{"ok":false}`, 503)
				return
			}
			calls = append(calls, msg.Chat+":details_edit")
			fmt.Fprint(w, `{"ok":true,"message_id":67890}`)
		case "/bot/v1/messages/sendReaction/":
			var msg struct {
				Chat     string `json:"chat_id"`
				ID       int64  `json:"message_id"`
				Reaction map[string]string
			}
			if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
				t.Error(err)
				return
			}
			if msg.ID != parent || msg.Reaction["type"] != "default_reaction" {
				t.Error("incorrect reaction target")
			}
			if failReaction {
				failReaction = false
				http.Error(w, `{"ok":false}`, 503)
				return
			}
			calls = append(calls, msg.Chat+":"+msg.Reaction["name"])
			fmt.Fprint(w, `{"ok":true}`)
		default:
			t.Error("unexpected API path", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer api.Close()
	newHandler := func() http.Handler {
		db := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}, Protocol: 2, Username: os.Getenv("TEST_VALKEY_USER"), Password: os.Getenv("TEST_VALKEY_PASSWORD"), DisableIdentity: true})
		t.Cleanup(func() { db.Close() })
		return handler(&service{zone: time.FixedZone("MSK", 3*3600), projectLabels: map[string]string{"example-desk": "💼 Example Desk"}, db: db, bot: bot{api.URL, "fixture", api.Client()}, firingReaction: "fire", resolvedReaction: "like"}, map[string]string{"dev": "channel-a", "test": "channel-b"}, "key")
	}
	f := sample(t)
	f.Subject.Labels["observability_profile"] = "example-desk-test"
	f.Subject.Labels["runbook"] = "https://runbook.example/guide"
	f.Fingerprint = fmt.Sprintf("integration-%d", time.Now().UnixNano())
	post := func(h http.Handler, route string, f finding) int {
		payload, _ := json.Marshal(f)
		req := httptest.NewRequest("POST", "/v1/findings/"+route, bytes.NewReader(payload))
		req.Header.Set("Authorization", "Bearer key")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w.Code
	}
	for _, failure := range []string{"details", "gallery edit", "reaction"} {
		if got := post(newHandler(), "dev", f); got != 502 {
			t.Fatal(failure+" failure", got)
		}
	}
	second := newHandler()
	for _, route := range []string{"dev", "test", "dev"} {
		if got := post(second, route, f); got != 204 {
			t.Fatal("firing", got)
		}
	}
	resolved := f
	resolved.EndsAt = f.StartsAt.Add(17 * time.Minute)
	resolved.Title = "[RESOLVED] " + f.Title
	if got := post(second, "dev", resolved); got != 502 {
		t.Fatal("edit failure", got)
	}
	second = newHandler()
	for _, event := range []finding{resolved, resolved, f} {
		if got := post(second, "dev", event); got != 204 {
			t.Fatal("status", got)
		}
	}
	if got := post(second, "test", resolved); got != 204 {
		t.Fatal("second channel", got)
	}
	want := "channel-a:header,channel-a:details,channel-a:details_edit,channel-a:fire,channel-b:header,channel-b:details,channel-b:details_edit,channel-b:fire," +
		"channel-a:resolved,channel-a:edit,channel-a:like,channel-b:resolved,channel-b:edit,channel-b:like"
	if strings.Join(calls, ",") != want {
		t.Fatalf("calls %v", calls)
	}
	w := httptest.NewRecorder()
	second.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, fragment := range []string{`telemost_delivery_stage_seconds_count{event="firing",stage="webhook_to_publish"}`, `telemost_delivery_stage_seconds_count{event="resolved",stage="publish_to_reaction"}`, `telemost_bot_api_requests_total{method="sendReaction",result="5xx"}`} {
		if !strings.Contains(w.Body.String(), fragment) {
			t.Error("missing metric", fragment)
		}
	}
}

// A definite rejection can be retried. A timeout after sending the body needs
// reconciliation because the bot may have accepted the message.
func TestUncertainAndRejectedPosts(t *testing.T) {
	addr := os.Getenv("TEST_VALKEY_ADDR")
	if addr == "" {
		t.Skip("requires a disposable Valkey cluster")
	}
	db := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}, Protocol: 2, Username: os.Getenv("TEST_VALKEY_USER"), Password: os.Getenv("TEST_VALKEY_PASSWORD"), DisableIdentity: true})
	defer db.Close()
	for _, ambiguous := range []bool{false, true} {
		t.Run(fmt.Sprintf("timeout=%v", ambiguous), func(t *testing.T) {
			var attempts atomic.Int32
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/bot/v1/messages/sendReaction/" {
					fmt.Fprint(w, `{"ok":true}`)
					return
				}
				if r.URL.Path != "/bot/v1/messages/sendText/" {
					t.Error(r.URL.Path)
				}
				var message struct {
					Thread int64 `json:"thread_id"`
				}
				if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
					t.Error(err)
				}
				if message.Thread != 0 {
					fmt.Fprint(w, `{"ok":true,"message_id":23456}`)
					return
				}
				n := attempts.Add(1)
				if n == 1 {
					if ambiguous {
						time.Sleep(150 * time.Millisecond)
						return
					}
					w.WriteHeader(429)
					fmt.Fprint(w, `{"ok":false}`)
					return
				}
				fmt.Fprint(w, `{"ok":true,"message_id":12345}`)
			}))
			defer api.Close()
			client := api.Client()
			client.Timeout = 50 * time.Millisecond
			s := service{db: db, bot: bot{api.URL, "fixture", client}, firingReaction: "fire", resolvedReaction: "like"}
			f := sample(t)
			f.Enrichments = nil
			f.Fingerprint = fmt.Sprint(time.Now().UnixNano())
			orphan := f
			orphan.Title = "[RESOLVED] " + f.Title
			if err := s.deliver(context.Background(), "chat", "dev", orphan, time.Now()); !errors.Is(err, errConflict) {
				t.Fatalf("orphan: %v", err)
			}
			if err := s.deliver(context.Background(), "chat", "dev", f, time.Now()); err == nil {
				t.Fatal("expected bot error")
			}
			err := s.deliver(context.Background(), "chat", "dev", f, time.Now())
			if ambiguous {
				if !errors.Is(err, errConflict) || attempts.Load() != 1 {
					t.Fatalf("ambiguous retry: %v, calls %d", err, attempts.Load())
				}
			} else if err != nil || attempts.Load() != 2 {
				t.Fatalf("definite retry: %v, calls %d", err, attempts.Load())
			}
		})
	}
}

func TestEditTextParent(t *testing.T) {
	const id = int64(12345)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg struct {
			ID     int64 `json:"message_id"`
			Thread int64 `json:"thread_id"`
			Text   string
		}
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path != "/bot/v1/messages/sendText/" || msg.ID != id || msg.Thread != 0 || msg.Text != "✅ resolved · test" {
			t.Error("expected an in-place text edit")
		}
		fmt.Fprintf(w, `{"ok":true,"message_id":%d}`, id)
	}))
	defer api.Close()
	b := bot{api.URL, "fixture", api.Client()}
	if err := b.editParent(context.Background(), "chat", state{Parent: id}, "✅ resolved · test"); err != nil {
		t.Fatal(err)
	}
}

func TestProjectHeading(t *testing.T) {
	labels := map[string]string{"market": "🪙 Market", "example-desk": "💼 Example Desk"}
	for profile, want := range map[string]string{"market-dev": "🪙 Market DEV", "example-desk-test": "💼 Example Desk TEST", "example-desk": "💼 Example Desk", "other-dev": "", "marketplace-dev": "", "market-": "", "": ""} {
		if got := projectHeading(profile, labels); got != want {
			t.Errorf("profile %q: got %q, want %q", profile, got, want)
		}
	}
}

func TestCompactCard(t *testing.T) {
	f := finding{Title: "Ошибки источника котировок · TRADINGVIEW_WS", Severity: "LOW", Description: "Details belong in the thread."}
	f.Subject.Labels = map[string]string{
		"observability_profile": "cex-dev",
		"runbook":               "https://runbook.example/guide#recovery",
	}
	want := "🪙 CEX DEV · 🔥 firing · LOW\n**Ошибки источника котировок · TRADINGVIEW_WS**"
	if card := f.header(false, map[string]string{"cex": "🪙 CEX"}); card != want {
		t.Fatalf("card: %q, want %q", card, want)
	}

	var keyboard struct {
		Layout  string
		Persist bool
		Buttons []cardButton
	}
	data, _ := compactKeyboard(f, "incident", true)
	if err := json.Unmarshal(data, &keyboard); err != nil {
		t.Fatal(err)
	}
	if keyboard.Layout != "false" || !keyboard.Persist || len(keyboard.Buttons) != 2 {
		t.Fatalf("unexpected keyboard: %+v", keyboard)
	}
	ai, runbook := keyboard.Buttons[0], keyboard.Buttons[1]
	if ai.Title != "ИИ" || len(ai.Directives) != 1 || ai.Directives[0].Name != analyzeAction ||
		ai.Directives[0].Payload == nil || ai.Directives[0].Payload.Incident != "incident" {
		t.Fatalf("unexpected AI button: %+v", ai)
	}
	if runbook.Title != "Ранбук" || len(runbook.Directives) != 1 ||
		runbook.Directives[0].Type != "open_uri" || runbook.Directives[0].URI != f.Subject.Labels["runbook"] {
		t.Fatalf("unexpected runbook button: %+v", runbook)
	}
	for _, link := range []string{"", "javascript:alert(1)", "//runbook.example/guide", "https://user@runbook.example/guide"} {
		f.Subject.Labels["runbook"] = link
		if keyboard, _ := compactKeyboard(f, "", false); len(keyboard) != 0 {
			t.Fatalf("unexpected keyboard for runbook %q", link)
		}
	}
}

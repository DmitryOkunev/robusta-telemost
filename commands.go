package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
)

const analysisAcknowledgement = "⏳ Запрос на ИИ-анализ отправлен."

const commandRetention = 30 * 24 * time.Hour

var commandPolls = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "telemost_command_polls_total", Help: "Bot API polling results.",
}, []string{"result"})

type botUpdate struct {
	ID         int64  `json:"update_id"`
	Timestamp  int64  `json:"timestamp"`
	Text       string `json:"text"`
	BotRequest *struct {
		Action struct {
			Name    string          `json:"name"`
			Payload json.RawMessage `json:"payload"`
		} `json:"server_action"`
		Errors []json.RawMessage `json:"errors"`
	} `json:"bot_request"`
	ThreadID int64 `json:"thread_id"`
	Chat     struct {
		ID string `json:"id"`
	} `json:"chat"`
	Reply struct {
		MessageID int64 `json:"message_id"`
	} `json:"reply_to_message"`
}

// A configured webhook disables polling even if the bot can send alert cards.
func (b bot) checkPollingMode(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.base+"/bot/v1/self/get", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "OAuth "+b.token)
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bot info returned HTTP %d", resp.StatusCode)
	}
	var info struct {
		OK         bool
		WebhookURL string `json:"webhook_url"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&info); err != nil {
		return err
	}
	if !info.OK {
		return errors.New("bot info returned ok=false")
	}
	if info.WebhookURL != "" {
		return errors.New("bot has a webhook configured; getUpdates cannot receive commands")
	}
	return nil
}

func (b bot) updates(ctx context.Context, offset int64) ([]botUpdate, error) {
	endpoint := fmt.Sprintf("%s/bot/v1/messages/getUpdates/?limit=25&offset=%d", b.base, offset)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "OAuth "+b.token)
	resp, err := b.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("getUpdates returned HTTP %d", resp.StatusCode)
	}
	var result struct {
		OK      *bool       `json:"ok"`
		Updates []botUpdate `json:"updates"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&result); err != nil {
		return nil, err
	}
	if result.OK != nil && !*result.OK {
		return nil, errors.New("getUpdates returned ok=false")
	}
	if result.Updates == nil {
		return nil, errors.New("getUpdates response missing updates")
	}
	return result.Updates, nil
}

// Thread chat IDs are derived from the parent chat ID and message ID.
func (u botUpdate) target(routes map[string]string) (chat string, parent int64) {
	for _, chat := range routes {
		if u.Chat.ID == chat {
			if u.ThreadID > 0 {
				return chat, u.ThreadID
			}
			return chat, u.Reply.MessageID
		}
		if suffix, ok := strings.CutPrefix(u.Chat.ID, "10"+chat+"_"); ok {
			parent, err := strconv.ParseInt(suffix, 10, 64)
			if err == nil && parent > 0 {
				return chat, parent
			}
		}
	}
	return "", 0
}

func contextKey(chat string, parent int64) string {
	return fmt.Sprintf("telemost:issuedebug:incident:%s:%d", chat, parent)
}

func (s *service) rememberIncident(ctx context.Context, chat, route string, parent int64, f finding, received time.Time) error {
	ev, ok := s.captureIncident(route, f, received)
	if !ok {
		return nil
	}
	value, err := json.Marshal(ev)
	if err == nil {
		err = s.db.Set(ctx, contextKey(chat, parent), value, commandRetention).Err()
	}
	return err
}

func (s *service) handleCommand(ctx context.Context, routes map[string]string, u botUpdate, now time.Time) error {
	button := u.BotRequest != nil
	if button {
		if len(u.BotRequest.Errors) > 0 || u.BotRequest.Action.Name != analyzeAction {
			return nil
		}
	} else if strings.TrimSpace(u.Text) != "/issuedebug" {
		return nil
	}
	if u.ID <= 0 || time.Unix(u.Timestamp, 0).Before(now.Add(-10*time.Minute)) {
		log.Printf("issuedebug update=%d ignored: invalid ID or stale timestamp", u.ID)
		return nil
	}
	chat, parent := u.target(routes)
	waitingForContext := false
	if button && chat != "" {
		var payload analysisPayload
		if json.Unmarshal(u.BotRequest.Action.Payload, &payload) != nil || len(payload.Incident) != 64 {
			return nil
		}
		id := payload.Incident
		if _, err := hex.DecodeString(id); err != nil {
			return nil
		}
		raw, err := s.db.Get(ctx, "telemost:incident:"+id).Bytes()
		if errors.Is(err, redis.Nil) {
			return nil
		}
		if err != nil {
			return err
		}
		var card state
		if err = json.Unmarshal(raw, &card); err != nil {
			return err
		}
		if card.ButtonChat != chat {
			return nil
		}
		if card.Phase == "sending_root" {
			return errConflict
		}
		waitingForContext = card.Phase == "root_sent" || card.Phase == "details_pending" || card.Phase == "sending_details"
		if parent != 0 && parent != card.Parent {
			// A callback in the channel may name the reply carrying the button.
			if u.Chat.ID != chat || u.ThreadID != 0 {
				return nil
			}
			if card.Phase == "sending_details" {
				return errConflict
			}
			if parent != card.DetailsMessage {
				return nil
			}
		}
		parent = card.Parent
	}
	if chat == "" || parent <= 0 {
		log.Printf("issuedebug update=%d ignored: unknown chat or missing parent (thread_id=%d reply_id=%d)", u.ID, u.ThreadID, u.Reply.MessageID)
		return nil
	}
	value, err := s.db.Get(ctx, contextKey(chat, parent)).Result()
	if errors.Is(err, redis.Nil) {
		if waitingForContext {
			return errConflict
		}
		log.Printf("issuedebug update=%d parent=%d ignored: no stored alert context", u.ID, parent)
		return nil
	}
	if err != nil {
		return err
	}
	var incident incidentContext
	if err := json.Unmarshal([]byte(value), &incident); err != nil {
		return err
	}
	profile := s.summary.Profiles[incident.Profile]
	source, enabled := s.holmes.config.Profiles[incident.Profile]
	if !enabled || routes[incident.Route] != chat || profile.Route != incident.Route ||
		profile.Cluster != incident.Evidence.Cluster || profile.Namespace != incident.Evidence.Namespace {
		log.Printf("issuedebug update=%d parent=%d ignored: profile mismatch", u.ID, parent)
		return nil
	}
	// Reserve the update before calling Holmes so a replay cannot post a duplicate.
	key := fmt.Sprintf("telemost:issuedebug:update:%d", u.ID)
	acquired, err := s.db.SetNX(ctx, key, "1", commandRetention).Result()
	if err != nil || !acquired {
		return err
	}
	// A failed acknowledgement must not prevent the requested investigation.
	if _, err := s.bot.publish(ctx, chat, analysisAcknowledgement, parent, nil, nil); err != nil {
		log.Printf("issuedebug update=%d parent=%d acknowledgement failed: %v", u.ID, parent, err)
	}
	log.Printf("issuedebug update=%d parent=%d starting investigation", u.ID, parent)
	job, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	result, err := s.investigate(job, investigation{
		profile: incident.Profile, chat: chat, parent: parent, source: source, evidence: incident.Evidence,
	})
	investigations.WithLabelValues(result).Inc()
	log.Printf("issuedebug update=%d parent=%d result=%s err=%v", u.ID, parent, result, err)
	return nil
}

func (s *service) pollCommands(ctx context.Context, routes map[string]string) {
	if err := s.bot.checkPollingMode(ctx); err != nil {
		log.Printf("issuedebug polling mode: %v", err)
	}
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var offset int64
	for {
		updates, err := s.bot.updates(ctx, offset)
		if err == nil {
			if len(updates) == 0 {
				commandPolls.WithLabelValues("empty").Inc()
			} else {
				commandPolls.WithLabelValues("updates").Inc()
			}
			for _, update := range updates {
				if err = s.handleCommand(ctx, routes, update, time.Now()); err != nil {
					break
				}
				offset = max(offset, update.ID+1)
			}
		}
		if err != nil && ctx.Err() == nil {
			commandPolls.WithLabelValues("error").Inc()
			log.Printf("issuedebug polling failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const commandRetention = 30 * 24 * time.Hour

type botUpdate struct {
	ID        int64  `json:"update_id"`
	Timestamp int64  `json:"timestamp"`
	Text      string `json:"text"`
	ThreadID  int64  `json:"thread_id"`
	Chat      struct {
		ID string `json:"id"`
	} `json:"chat"`
	Reply struct {
		MessageID int64 `json:"message_id"`
	} `json:"reply_to_message"`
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
		Updates []botUpdate `json:"updates"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&result); err != nil {
		return nil, err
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

func (s *service) rememberIncident(ctx context.Context, chat, route string, parent int64, f finding, received time.Time) {
	ev, ok := s.captureIncident(route, f, received)
	if !ok {
		return
	}
	value, err := json.Marshal(ev)
	if err == nil {
		err = s.db.Set(ctx, contextKey(chat, parent), value, commandRetention).Err()
	}
	if err != nil {
		log.Printf("could not retain investigation context: %v", err)
	}
}

func (s *service) handleCommand(ctx context.Context, routes map[string]string, u botUpdate, now time.Time) error {
	if u.ID <= 0 || strings.TrimSpace(u.Text) != "/issuedebug" || time.Unix(u.Timestamp, 0).Before(now.Add(-10*time.Minute)) {
		return nil
	}
	chat, parent := u.target(routes)
	if chat == "" || parent <= 0 {
		return nil
	}
	value, err := s.db.Get(ctx, contextKey(chat, parent)).Result()
	if errors.Is(err, redis.Nil) {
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
		return nil
	}
	// Reserve the update before calling Holmes so a replay cannot post a duplicate.
	key := fmt.Sprintf("telemost:issuedebug:update:%d", u.ID)
	acquired, err := s.db.SetNX(ctx, key, "1", commandRetention).Result()
	if err != nil || !acquired {
		return err
	}
	job, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	result, err := s.investigate(job, investigation{
		profile: incident.Profile, chat: chat, parent: parent, source: source, evidence: incident.Evidence,
	})
	investigations.WithLabelValues(result).Inc()
	if err != nil {
		log.Printf("issuedebug %s: %v", result, err)
	}
	return nil
}

func (s *service) pollCommands(ctx context.Context, routes map[string]string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var offset int64
	for {
		updates, err := s.bot.updates(ctx, offset)
		if err == nil {
			for _, update := range updates {
				if err = s.handleCommand(ctx, routes, update, time.Now()); err != nil {
					break
				}
				offset = max(offset, update.ID+1)
			}
		}
		if err != nil && ctx.Err() == nil {
			log.Printf("issuedebug polling failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

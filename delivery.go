package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const swapScript = `
local value = redis.call('GET', KEYS[1]) or ''
if value ~= ARGV[1] then return 0 end
if ARGV[2] == '' then redis.call('DEL', KEYS[1])
elseif tonumber(ARGV[3]) > 0 then redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[3])
else redis.call('SET', KEYS[1], ARGV[2]) end
return 1`

type state struct {
	Phase           string
	Parent          int64
	ResolvedCaption string          `json:",omitempty"`
	Images          []galleryImage  `json:",omitempty"`
	ButtonChat      string          `json:",omitempty"`
	Keyboard        json.RawMessage `json:",omitempty"`
	PublishedMillis int64           `json:",omitempty"`
	Compact         bool            `json:",omitempty"`
	DetailsMessage  int64           `json:",omitempty"`
	DetailsEdit     *galleryEdit    `json:",omitempty"`
}

type galleryEdit struct {
	Caption  string
	Images   []galleryImage
	Keyboard json.RawMessage
}

type service struct {
	sources                          map[string]projectSource
	holmes                           *holmesWorker
	summary                          summarySettings
	zone                             *time.Location
	projectLabels                    map[string]string
	db                               redis.Cmdable
	bot                              bot
	firingReaction, resolvedReaction string
	// Serialize reactions and sends for one incident in a single service replica.
	locks [256]sync.Mutex
}

var errConflict = errors.New("notification requires a prior delivery or reconciliation")

func stateValue(s state) string {
	if s.Phase == "" {
		return ""
	}
	v, _ := json.Marshal(s)
	return string(v)
}

func (s *service) swap(ctx context.Context, key string, from, to state) error {
	var seconds int
	if to.Phase == "closed" {
		seconds = 30 * 86400
	}
	n, err := s.db.Eval(ctx, swapScript, []string{key}, stateValue(from), stateValue(to), seconds).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return errConflict
	}
	return nil
}

func incidentID(chat string, f finding) [32]byte {
	data, _ := json.Marshal([]string{chat, f.Subject.Labels["cluster"], f.Fingerprint, f.StartsAt.UTC().Format(time.RFC3339Nano)})
	return sha256.Sum256(data)
}

func (s *service) deliver(ctx context.Context, chat, route string, f finding, received time.Time) error {
	digest := incidentID(chat, f)
	lock := &s.locks[digest[0]]
	lock.Lock()
	defer lock.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	key := fmt.Sprintf("telemost:incident:%x", digest)
	raw, err := s.db.Get(ctx, key).Result()
	var current state
	switch {
	case errors.Is(err, redis.Nil):
	case err != nil:
		return err
	default:
		if err = json.Unmarshal([]byte(raw), &current); err != nil {
			return err
		}
	}
	resolved := f.resolved()
	switch current.Phase {
	case "closed":
		return nil
	case "open":
		if !resolved {
			return nil
		}
	case "details_pending":
		if resolved {
			return errConflict
		}
	case "root_sent", "reply_sent", "parent_edited":
	case "":
		if resolved {
			return errConflict
		}
	default:
		return errConflict
	}
	if current.Phase == "" {
		current, err = s.openCard(ctx, key, chat, f, received)
		if err != nil {
			return err
		}
	}
	if current.Phase == "details_pending" {
		current, err = s.postDetails(ctx, key, chat, route, fmt.Sprintf("%x", digest), current, f, received)
		if err != nil {
			return err
		}
	}
	if current.Phase == "root_sent" && !resolved {
		if err = s.rememberIncident(ctx, chat, route, current.Parent, f, received); err != nil {
			return err
		}
		if !current.Compact && len(current.Images) > 0 && len(current.Keyboard) > 0 {
			caption, _ := analysisKeyboard(f, f.message(false, s.projectLabels), fmt.Sprintf("%x", digest))
			if err := s.bot.editParent(ctx, chat, current, limitMessage(caption)); err != nil {
				var rejected rejection
				if !errors.As(err, &rejected) || (rejected.status != 400 && rejected.status != 415) {
					return err
				}
				// The original gallery already includes the dashboard links.
				log.Printf("gallery buttons rejected: %v", err)
				plain := current
				plain.Keyboard, plain.ButtonChat = nil, ""
				plain.ResolvedCaption = limitMessage(f.message(true, s.projectLabels))
				if err := s.swap(ctx, key, current, plain); err != nil {
					return err
				}
				current = plain
			}
		}
	}
	if edit := current.DetailsEdit; current.Phase == "root_sent" && edit != nil {
		updated := current
		updated.DetailsEdit = nil
		err := s.bot.editMessage(ctx, chat, current.DetailsMessage, current.Parent, edit.Caption, edit.Images, edit.Keyboard)
		if err != nil {
			var rejected rejection
			if !errors.As(err, &rejected) || (rejected.status != 400 && rejected.status != 415) {
				return err
			}
			// The initial reply still contains the graphs and navigation links.
			log.Printf("thread gallery edit rejected: %v", err)
			updated.ButtonChat = ""
		}
		if err := s.swap(ctx, key, current, updated); err != nil {
			return err
		}
		current = updated
	}
	if resolved && (current.Phase == "open" || current.Phase == "root_sent") {
		current, err = s.postResolution(ctx, key, chat, route, current, f, received)
		if err != nil {
			return err
		}
	}
	// Version 0.1 stored only the parent ID. Preserve its existing gallery
	// when the original attachment references are unavailable.
	if current.Phase == "reply_sent" && current.ResolvedCaption != "" {
		if err = s.bot.editParent(ctx, chat, current, current.ResolvedCaption); err != nil {
			return err
		}
		edited := state{ButtonChat: current.ButtonChat, Phase: "parent_edited", Parent: current.Parent, PublishedMillis: current.PublishedMillis, DetailsMessage: current.DetailsMessage}
		if err = s.swap(ctx, key, current, edited); err != nil {
			return err
		}
		current = edited
	}
	name, next := s.firingReaction, "open"
	if current.Phase == "reply_sent" || current.Phase == "parent_edited" {
		name, next = s.resolvedReaction, "closed"
	}
	if err = s.bot.react(ctx, chat, current.Parent, name); err != nil {
		return err
	}
	if current.PublishedMillis != 0 {
		observeDelay("publish_to_reaction", next == "closed", time.UnixMilli(current.PublishedMillis))
	}
	updated := current
	updated.PublishedMillis = 0
	updated.Phase = next
	if err := s.swap(ctx, key, current, updated); err != nil {
		return err
	}
	return nil
}

// A rejected send is safe to retry. Keep the reservation on an ambiguous
// result because Telemost may already have posted the message.
func (s *service) publishReserved(ctx context.Context, key string, current, claim state, send func() (botResponse, error)) (botResponse, error) {
	if err := s.swap(ctx, key, current, claim); err != nil {
		return botResponse{}, err
	}
	response, err := send()
	var rejected rejection
	if errors.As(err, &rejected) {
		if restoreErr := s.swap(ctx, key, claim, current); restoreErr != nil {
			return botResponse{}, errors.Join(err, restoreErr)
		}
	}
	return response, err
}

func (s *service) cardCaption(f finding, resolved bool) string {
	return limitMessage(f.header(resolved, s.projectLabels) + "\n" + s.incidentTimes(f, resolved))
}

func (s *service) openCard(ctx context.Context, key, chat string, f finding, received time.Time) (state, error) {
	claim := state{Phase: "sending_root", Compact: true}
	response, err := s.publishReserved(ctx, key, state{}, claim, func() (botResponse, error) {
		return s.bot.publish(ctx, chat, s.cardCaption(f, false), 0, nil, nil)
	})
	if err != nil {
		return state{}, err
	}
	posted := state{
		Phase: "details_pending", Parent: response.MessageID, Compact: true,
		PublishedMillis: time.Now().UnixMilli(),
	}
	observeDelay("webhook_to_publish", false, received)
	return posted, s.swap(ctx, key, claim, posted)
}

func (s *service) postDetails(ctx context.Context, key, chat, route, incident string, current state, f finding, received time.Time) (state, error) {
	images, err := f.graphs()
	if err != nil {
		log.Printf("cannot render alert graphs: %v", err)
	}
	_, analysis := s.captureIncident(route, f, received)
	keyboard, links := compactKeyboard(s.navigation(route, f, received), incident, analysis)
	// Drop duplicate Grafana links from Robusta's enrichment while preserving
	// other text blocks and links.
	lines := slices.DeleteFunc(strings.Split(f.details(), "\n"), func(line string) bool {
		for _, part := range strings.Split(line, " · ") {
			if !slices.Contains(links, part) {
				return false
			}
		}
		return true
	})
	details := strings.Join(lines, "\n")
	if details == "" && len(images) == 0 && len(keyboard) > 0 {
		details = f.title()
	}
	posted := current
	posted.Phase = "root_sent"
	if details == "" && len(images) == 0 && len(keyboard) == 0 {
		return posted, s.swap(ctx, key, current, posted)
	}
	claim := current
	claim.Phase = "sending_details"
	if analysis {
		claim.ButtonChat = chat
	}
	fallback := limitMessage(strings.TrimSpace(details + "\n" + strings.Join(links, " · ")))
	details = limitMessage(details)
	response, err := s.publishReserved(ctx, key, current, claim, func() (botResponse, error) {
		if len(images) > 0 {
			return s.bot.publish(ctx, chat, fallback, current.Parent, images, nil)
		}
		response, err := s.bot.publish(ctx, chat, details, current.Parent, nil, keyboard)
		var rejected rejection
		if len(keyboard) > 0 && errors.As(err, &rejected) && (rejected.status == 400 || rejected.status == 415) {
			log.Printf("thread buttons rejected: %v", err)
			keyboard = nil
			return s.bot.publish(ctx, chat, fallback, current.Parent, nil, nil)
		}
		return response, err
	})
	if err != nil {
		return state{}, err
	}
	if len(images) > 0 && len(keyboard) > 0 {
		if err := response.validateGalleryImages(len(images)); err != nil {
			log.Printf("cannot add buttons to thread gallery: %v", err)
			keyboard = nil
		} else {
			posted.DetailsMessage = response.MessageID
			posted.DetailsEdit = &galleryEdit{Caption: details, Images: response.Images, Keyboard: keyboard}
		}
	}
	if analysis && len(keyboard) > 0 {
		posted.ButtonChat = chat
		posted.DetailsMessage = response.MessageID
	}
	return posted, s.swap(ctx, key, claim, posted)
}

func (s *service) postResolution(ctx context.Context, key, chat, route string, current state, f finding, received time.Time) (state, error) {
	summary := s.resolution(ctx, route, f, !current.Compact)
	caption := f.header(true, s.projectLabels) + "\n" + summary
	var images [][]byte
	if !current.Compact {
		// Incidents created by older releases keep their original gallery and caption.
		var err error
		images, err = f.graphs()
		if err != nil {
			return state{}, err
		}
		caption = withSummary(f.message(true, s.projectLabels), summary)
	}
	claim := current
	claim.Phase = "sending_reply"
	_, err := s.publishReserved(ctx, key, current, claim, func() (botResponse, error) {
		return s.bot.publish(ctx, chat, limitMessage(caption), current.Parent, images, nil)
	})
	if err != nil {
		return state{}, err
	}
	posted := current
	posted.Phase = "reply_sent"
	posted.PublishedMillis = time.Now().UnixMilli()
	if posted.Compact {
		posted.ResolvedCaption = s.cardCaption(f, true)
	} else if posted.ResolvedCaption != "" {
		posted.ResolvedCaption = withSummary(posted.ResolvedCaption, summary)
	}
	observeDelay("webhook_to_publish", true, received)
	return posted, s.swap(ctx, key, claim, posted)
}

// mautrix-telegram - A Matrix-Telegram puppeting bridge.
// Copyright (C) 2026 Vsevolod Hulchuk
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Homeservers other than Beeper's don't send room tags or push rules to appservices,
// so favourite, archive and mute changes made in a Matrix client never reach the bridge.
// syncMatrixSettings fills that gap: it /syncs as the user's double puppet, asking only
// for room tags and push rules, and passes changes to HandleRoomTag and HandleMute.

const matrixSettingsSyncTimeout = 30 * time.Second

var matrixSettingsFilter = func() string {
	everything := []event.Type{{Type: "*"}}
	filter, _ := json.Marshal(&mautrix.Filter{
		Presence:    &mautrix.FilterPart{NotTypes: everything},
		AccountData: &mautrix.FilterPart{Types: []event.Type{event.AccountDataPushRules}},
		Room: &mautrix.RoomFilter{
			Ephemeral:   &mautrix.FilterPart{NotTypes: everything},
			AccountData: &mautrix.FilterPart{Types: []event.Type{event.AccountDataRoomTags}},
			State:       &mautrix.FilterPart{NotTypes: everything},
			Timeline:    &mautrix.FilterPart{NotTypes: everything},
		},
	})
	return string(filter)
}()

// pushRules is the part of m.push_rules that says which rooms are muted.
type pushRules struct {
	Global struct {
		Override []pushRule `json:"override"`
		Room     []pushRule `json:"room"`
	} `json:"global"`
}

type pushRule struct {
	RuleID     string            `json:"rule_id"`
	Enabled    bool              `json:"enabled"`
	Actions    []json.RawMessage `json:"actions"`
	Conditions []struct {
		Kind    string `json:"kind"`
		Key     string `json:"key"`
		Pattern string `json:"pattern"`
	} `json:"conditions"`
}

func (rule *pushRule) notifies() bool {
	for _, action := range rule.Actions {
		var name string
		if json.Unmarshal(action, &name) == nil && name == "notify" {
			return true
		}
	}
	return false
}

// mutedRooms returns the rooms that don't notify: those with an override rule matching
// the room ID (how Element mutes) or a room rule (how the bridge mutes), without notify.
func (rules *pushRules) mutedRooms() map[id.RoomID]bool {
	muted := make(map[id.RoomID]bool)
	for _, rule := range rules.Global.Override {
		if !rule.Enabled || rule.notifies() {
			continue
		}
		for _, cond := range rule.Conditions {
			if cond.Kind == "event_match" && cond.Key == "room_id" {
				muted[id.RoomID(cond.Pattern)] = true
			}
		}
	}
	for _, rule := range rules.Global.Room {
		if rule.Enabled && !rule.notifies() {
			muted[id.RoomID(rule.RuleID)] = true
		}
	}
	return muted
}

func (tc *TelegramClient) syncMatrixSettings(ctx context.Context) {
	log := zerolog.Ctx(ctx).With().Str("action", "sync matrix settings").Logger()
	ctx = log.WithContext(ctx)
	if tc.metadata.IsBot {
		return
	}
	intent, ok := tc.userLogin.User.DoublePuppet(ctx).(*matrix.ASIntent)
	if !ok || intent == nil {
		log.Debug().Msg("No double puppet, not syncing favourites, archive and mutes to Telegram")
		return
	}
	client := intent.Matrix().Client

	var since string
	tags := make(map[id.RoomID]*event.TagEventContent)
	var muted map[id.RoomID]bool
	for ctx.Err() == nil {
		resp, err := client.FullSyncRequest(ctx, mautrix.ReqSync{
			Timeout:     int(matrixSettingsSyncTimeout.Milliseconds()),
			Since:       since,
			FilterID:    matrixSettingsFilter,
			SetPresence: event.PresenceOffline,
		})
		if err != nil {
			if ctx.Err() != nil {
				return
			} else if errors.Is(err, mautrix.MUnknownToken) {
				log.Err(err).Msg("Double puppet token rejected, stopping settings sync")
				return
			}
			log.Err(err).Msg("Settings sync failed, retrying in 10 seconds")
			select {
			case <-time.After(10 * time.Second):
			case <-ctx.Done():
			}
			continue
		}
		// The first sync gives the current state, which Telegram already has.
		initial := since == ""
		since = resp.NextBatch

		for roomID, room := range resp.Rooms.Join {
			for _, evt := range room.AccountData.Events {
				if evt.Type.Type != event.AccountDataRoomTags.Type {
					continue
				}
				if err = evt.Content.ParseRaw(event.AccountDataRoomTags); err != nil {
					log.Warn().Err(err).Stringer("room_id", roomID).Msg("Failed to parse room tags")
					continue
				}
				content := evt.Content.AsTag()
				prev, ok := tags[roomID]
				if !ok {
					// A room that had no tags yet: only what was just added changed.
					prev = &event.TagEventContent{}
				}
				tags[roomID] = content
				if !initial {
					tc.applyMatrixRoomTags(ctx, roomID, evt, content, prev)
				}
			}
		}
		for _, evt := range resp.AccountData.Events {
			if evt.Type.Type != event.AccountDataPushRules.Type {
				continue
			}
			var rules pushRules
			if err = json.Unmarshal(evt.Content.VeryRaw, &rules); err != nil {
				log.Warn().Err(err).Msg("Failed to parse push rules")
				continue
			}
			newMuted := rules.mutedRooms()
			if !initial {
				for roomID := range newMuted {
					if !muted[roomID] {
						tc.applyMatrixMute(ctx, roomID, true)
					}
				}
				for roomID := range muted {
					if !newMuted[roomID] {
						tc.applyMatrixMute(ctx, roomID, false)
					}
				}
			}
			muted = newMuted
		}
	}
}

// ownPortal returns the portal for a room if it's one of this login's Telegram chats.
func (tc *TelegramClient) ownPortal(ctx context.Context, roomID id.RoomID) *bridgev2.Portal {
	portal, err := tc.main.Bridge.GetPortalByMXID(ctx, roomID)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Stringer("room_id", roomID).Msg("Failed to get portal")
		return nil
	} else if portal == nil || (portal.Receiver != "" && portal.Receiver != tc.loginID) {
		return nil
	}
	return portal
}

func (tc *TelegramClient) applyMatrixRoomTags(ctx context.Context, roomID id.RoomID, evt *event.Event, content, prev *event.TagEventContent) {
	portal := tc.ownPortal(ctx, roomID)
	if portal == nil {
		return
	}
	log := zerolog.Ctx(ctx).With().Str("portal_id", string(portal.ID)).Logger()
	err := tc.HandleRoomTag(log.WithContext(ctx), &bridgev2.MatrixRoomTag{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.TagEventContent]{
			Event:   evt,
			Content: content,
			Portal:  portal,
		},
		PrevContent: prev,
	})
	if err != nil {
		log.Err(err).Msg("Failed to apply Matrix room tags to Telegram")
	}
}

func (tc *TelegramClient) applyMatrixMute(ctx context.Context, roomID id.RoomID, muted bool) {
	portal := tc.ownPortal(ctx, roomID)
	if portal == nil {
		return
	}
	log := zerolog.Ctx(ctx).With().Str("portal_id", string(portal.ID)).Bool("muted", muted).Logger()
	// The bridge mutes rooms itself when chats are muted on Telegram, and Telegram's
	// mute may have an end time that a push rule can't express: don't overwrite it.
	userPortal, err := tc.main.Bridge.DB.UserPortal.Get(ctx, tc.userLogin.UserLogin, portal.PortalKey)
	if err != nil {
		log.Err(err).Msg("Failed to get current mute state")
		return
	} else if userPortal != nil && userPortal.MutedUntil.After(time.Now()) == muted {
		return
	}
	content := &event.BeeperMuteEventContent{}
	mutedUntil := bridgev2.Unmuted
	if muted {
		mutedUntil = time.Unix(math.MaxInt32, 0)
		content.MutedUntil = -1
	}
	err = tc.HandleMute(log.WithContext(ctx), &bridgev2.MatrixMute{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.BeeperMuteEventContent]{
			Content: content,
			Portal:  portal,
		},
	})
	if err != nil {
		log.Err(err).Msg("Failed to apply Matrix mute to Telegram")
		return
	}
	log.Debug().Msg("Applied Matrix mute to Telegram")
	// Telegram doesn't send back what this session changed, and without knowing it the next change from either side
	// would look like the state that's already there.
	if userPortal == nil {
		userPortal = database.UserPortalFor(tc.userLogin.UserLogin, portal.PortalKey)
	}
	update := userPortal.CopyWithoutValues()
	update.MutedUntil = mutedUntil
	if err = tc.main.Bridge.DB.UserPortal.Put(ctx, update); err != nil {
		log.Err(err).Msg("Failed to save the mute state")
	}
}

// liftExpiredMutes unmutes rooms whose mute on Telegram had an end that passed, as Telegram doesn't tell about it and
// a push rule has no end.
func (tc *TelegramClient) liftExpiredMutes(ctx context.Context) {
	if tc.metadata.IsBot {
		return
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
		userPortals, err := tc.main.Bridge.DB.UserPortal.GetAllForLogin(ctx, tc.userLogin.UserLogin)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to get mutes to check which ran out")
			continue
		}
		for _, userPortal := range userPortals {
			if userPortal.MutedUntil.After(bridgev2.Unmuted) && userPortal.MutedUntil.Before(time.Now()) {
				if err = tc.queueMutedUntil(userPortal.Portal, &bridgev2.Unmuted); err != nil {
					zerolog.Ctx(ctx).Err(err).Str("portal_id", string(userPortal.Portal.ID)).Msg("Failed to lift a mute that ran out")
				}
			}
		}
	}
}

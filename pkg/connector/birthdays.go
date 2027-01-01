// mautrix-telegram - A Matrix-Telegram puppeting bridge.
// Copyright (C) 2027 Vsevolod Hulchuk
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
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/connector/ids"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tgerr"
)

// The birthdays people show to the user on Telegram, for the apps to fill theirs in. Telegram tells them one person at a
// time, as its apps ask when a profile is opened, so they're asked for slowly, in the background, and kept for a day.
//
//	GET /_matrix/provision/v3/seva/birthdays
//	  -> {"birthdays": [{"room_id", "birthday": "1990-05-17" | "--05-17"}], "checked": n, "total": n, "done": true}

const (
	birthdayInterval = 2 * time.Second
	birthdaysKept    = 24 * time.Hour
	maxBirthdayChats = 300
)

type roomBirthday struct {
	RoomID   id.RoomID `json:"room_id"`
	Birthday string    `json:"birthday"`
}

type birthdayLookup struct {
	lock      sync.Mutex
	started   time.Time
	birthdays []roomBirthday
	checked   int
	total     int
	done      bool
}

type birthdayLookups struct {
	lock    sync.Mutex
	byLogin map[networkid.UserLoginID]*birthdayLookup
}

func (tc *TelegramConnector) registerBirthdayRoutes() {
	provConn, ok := tc.Bridge.Matrix.(bridgev2.MatrixConnectorWithProvisioning)
	if !ok {
		return
	}
	prov := provConn.GetProvisioning()
	if prov == nil {
		return
	}
	lookups := &birthdayLookups{byLogin: make(map[networkid.UserLoginID]*birthdayLookup)}
	prov.GetRouter().HandleFunc("GET /v3/seva/birthdays", func(w http.ResponseWriter, r *http.Request) {
		birthdays := make([]roomBirthday, 0)
		checked, total, done := 0, 0, true
		for _, login := range prov.GetUser(r).GetUserLogins() {
			client, ok := login.Client.(*TelegramClient)
			if !ok || !client.IsLoggedIn() {
				continue
			}
			lookup := lookups.get(tc, login, client)
			lookup.lock.Lock()
			birthdays = append(birthdays, lookup.birthdays...)
			checked += lookup.checked
			total += lookup.total
			done = done && lookup.done
			lookup.lock.Unlock()
		}
		exhttp.WriteJSONResponse(w, http.StatusOK, map[string]any{
			"birthdays": birthdays, "checked": checked, "total": total, "done": done,
		})
	})
}

// get returns the login's lookup, and starts one if there's none from the last day.
func (bl *birthdayLookups) get(tc *TelegramConnector, login *bridgev2.UserLogin, client *TelegramClient) *birthdayLookup {
	bl.lock.Lock()
	defer bl.lock.Unlock()
	lookup, ok := bl.byLogin[login.ID]
	if ok && time.Since(lookup.started) < birthdaysKept {
		return lookup
	}
	lookup = &birthdayLookup{started: time.Now()}
	bl.byLogin[login.ID] = lookup
	ctx := login.Log.With().Str("action", "look up birthdays").Logger().WithContext(tc.Bridge.BackgroundCtx)
	go func() {
		err := lookup.run(ctx, tc, login, client)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to look up birthdays")
		}
		lookup.lock.Lock()
		lookup.done = true
		lookup.lock.Unlock()
	}()
	return lookup
}

func (lookup *birthdayLookup) run(ctx context.Context, tc *TelegramConnector, login *bridgev2.UserLogin, client *TelegramClient) error {
	portals, err := tc.Bridge.GetAllPortalsWithMXID(ctx)
	if err != nil {
		return fmt.Errorf("failed to get portals: %w", err)
	}
	var chats []*bridgev2.Portal
	for _, portal := range portals {
		if portal.Receiver == login.ID && portal.RoomType == database.RoomTypeDM && portal.OtherUserID != "" && len(chats) < maxBirthdayChats {
			chats = append(chats, portal)
		}
	}
	lookup.lock.Lock()
	lookup.total = len(chats)
	lookup.lock.Unlock()
	for _, portal := range chats {
		birthday, err := client.getBirthday(ctx, portal)
		if wait, ok := tgerr.AsFloodWait(err); ok {
			// Asked too much: what there is has to do, rather than disturb the account.
			return fmt.Errorf("told to wait for %s: %w", wait, err)
		} else if err != nil {
			zerolog.Ctx(ctx).Debug().Err(err).Str("portal_id", string(portal.ID)).Msg("Failed to get a birthday")
		}
		lookup.lock.Lock()
		lookup.checked++
		if birthday != "" {
			lookup.birthdays = append(lookup.birthdays, roomBirthday{RoomID: portal.MXID, Birthday: birthday})
		}
		lookup.lock.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(birthdayInterval):
		}
	}
	return nil
}

func (tc *TelegramClient) getBirthday(ctx context.Context, portal *bridgev2.Portal) (string, error) {
	peerType, userID, err := ids.ParseUserID(portal.OtherUserID)
	if err != nil || peerType != ids.PeerTypeUser || userID == tc.telegramUserID {
		return "", err
	}
	peer, _, err := tc.inputPeerForPortalID(ctx, portal.ID)
	if err != nil {
		return "", err
	}
	user, ok := peer.(*tg.InputPeerUser)
	if !ok {
		return "", nil
	}
	full, err := tc.client.API().UsersGetFullUser(ctx, &tg.InputUser{UserID: user.UserID, AccessHash: user.AccessHash})
	if err != nil {
		return "", err
	}
	birthday, ok := full.FullUser.GetBirthday()
	if !ok {
		return "", nil
	}
	return formatBirthday(birthday), nil
}

// formatBirthday writes it as vCards do, without the year where it isn't shown.
func formatBirthday(birthday tg.Birthday) string {
	if year, ok := birthday.GetYear(); ok && year > 0 {
		return fmt.Sprintf("%04d-%02d-%02d", year, birthday.Month, birthday.Day)
	}
	return fmt.Sprintf("--%02d-%02d", birthday.Month, birthday.Day)
}

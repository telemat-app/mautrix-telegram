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
	"fmt"
	"net/http"
	"strconv"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"golang.org/x/sync/errgroup"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/connector/ids"
	"go.mau.fi/mautrix-telegram/pkg/connector/media"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
)

// The profile pictures a person or group has and had, as Telegram's own apps show them, newest first. Each is copied to
// the homeserver when it's first asked for, so they're listed a few at a time.
//
//	GET /_matrix/provision/v3/seva/profile-photos?user=@telegram_1:example.com | room=!a:example.com &offset=0 &limit=10
//	  -> {"photos": [{"id", "mxc", "date", "width", "height", "current"}], "total": n}

const maxProfilePhotos = 20

type profilePhoto struct {
	ID     string              `json:"id"`
	MXC    id.ContentURIString `json:"mxc"`
	Date   int                 `json:"date"`
	Width  int                 `json:"width,omitempty"`
	Height int                 `json:"height,omitempty"`
	// Whether it's the avatar the person or room has on Matrix.
	Current bool `json:"current,omitempty"`
}

func (tc *TelegramConnector) registerProfilePhotoRoutes() {
	provConn, ok := tc.Bridge.Matrix.(bridgev2.MatrixConnectorWithProvisioning)
	if !ok {
		return
	}
	prov := provConn.GetProvisioning()
	if prov == nil {
		return
	}
	prov.GetRouter().HandleFunc("GET /v3/seva/profile-photos", func(w http.ResponseWriter, r *http.Request) {
		tc.getProfilePhotos(w, r, prov)
	})
}

func (tc *TelegramConnector) getProfilePhotos(w http.ResponseWriter, r *http.Request, prov bridgev2.IProvisioningAPI) {
	ctx := r.Context()
	query := r.URL.Query()
	offset, _ := strconv.Atoi(query.Get("offset"))
	limit, _ := strconv.Atoi(query.Get("limit"))
	if limit <= 0 || limit > maxProfilePhotos {
		limit = maxProfilePhotos
	}
	offset = max(0, offset)

	var portalID networkid.PortalID
	var avatarID networkid.AvatarID
	if userID := query.Get("user"); userID != "" {
		ghost, err := tc.Bridge.GetGhostByMXID(ctx, id.UserID(userID))
		if err != nil || ghost == nil {
			mautrix.MNotFound.WithMessage("Not a Telegram user").Write(w)
			return
		}
		avatarID = ghost.AvatarID
		peerType, peerID, err := ids.ParseUserID(ghost.ID)
		if err != nil {
			mautrix.MNotFound.WithMessage("Not a Telegram user").Write(w)
			return
		}
		portalID = ids.MakePortalID(peerType, peerID)
	} else {
		portal, err := tc.Bridge.GetPortalByMXID(ctx, id.RoomID(query.Get("room")))
		if err != nil || portal == nil {
			mautrix.MNotFound.WithMessage("Not a Telegram chat").Write(w)
			return
		}
		avatarID = portal.AvatarID
		portalID = portal.ID
	}

	// The accounts know different people: the first one that knows this one is asked.
	var lastErr error
	for _, login := range prov.GetUser(r).GetUserLogins() {
		client, ok := login.Client.(*TelegramClient)
		if !ok || !client.IsLoggedIn() {
			continue
		}
		photos, total, err := client.listProfilePhotos(ctx, portalID, offset, limit)
		if err != nil {
			lastErr = err
			continue
		}
		exhttp.WriteJSONResponse(w, http.StatusOK, map[string]any{
			"photos": client.transferProfilePhotos(ctx, photos, avatarID),
			"total":  total,
		})
		return
	}
	zerolog.Ctx(ctx).Err(lastErr).Str("portal_id", string(portalID)).Msg("Failed to list profile photos")
	mautrix.MNotFound.WithMessage("Telegram didn't give the pictures").Write(w)
}

func (tc *TelegramClient) listProfilePhotos(ctx context.Context, portalID networkid.PortalID, offset, limit int) ([]tg.PhotoClass, int, error) {
	peer, _, err := tc.inputPeerForPortalID(ctx, portalID)
	if err != nil {
		return nil, 0, err
	}
	if user, ok := peer.(*tg.InputPeerUser); ok {
		resp, err := tc.client.API().PhotosGetUserPhotos(ctx, &tg.PhotosGetUserPhotosRequest{
			UserID: &tg.InputUser{UserID: user.UserID, AccessHash: user.AccessHash},
			Offset: offset,
			Limit:  limit,
		})
		if err != nil {
			return nil, 0, err
		}
		photos := resp.GetPhotos()
		if slice, ok := resp.(*tg.PhotosPhotosSlice); ok {
			return photos, slice.Count, nil
		}
		return photos, offset + len(photos), nil
	}

	// A group's or channel's are the messages that changed its picture.
	resp, err := tc.client.API().MessagesSearch(ctx, &tg.MessagesSearchRequest{
		Peer:      peer,
		Filter:    &tg.InputMessagesFilterChatPhotos{},
		AddOffset: offset,
		Limit:     limit,
	})
	if err != nil {
		return nil, 0, err
	}
	modified, ok := resp.AsModified()
	if !ok {
		return nil, 0, fmt.Errorf("unexpected response type %T", resp)
	}
	var photos []tg.PhotoClass
	for _, msg := range modified.GetMessages() {
		service, ok := msg.(*tg.MessageService)
		if !ok {
			continue
		}
		if action, ok := service.Action.(*tg.MessageActionChatEditPhoto); ok {
			photos = append(photos, action.Photo)
		}
	}
	total := offset + len(modified.GetMessages())
	if counted, ok := resp.(interface{ GetCount() int }); ok {
		total = counted.GetCount()
	}
	return photos, total, nil
}

func (tc *TelegramClient) transferProfilePhotos(ctx context.Context, photos []tg.PhotoClass, avatarID networkid.AvatarID) []*profilePhoto {
	results := make([]*profilePhoto, len(photos))
	var group errgroup.Group
	group.SetLimit(4)
	for i, photoClass := range photos {
		photo, ok := photoClass.(*tg.Photo)
		if !ok {
			continue
		}
		group.Go(func() error {
			mxc, _, info, err := media.NewTransferer(tc.client.API()).WithPhoto(photo).Transfer(ctx, tc.main.Store, tc.main.Bridge.Bot)
			if err != nil {
				zerolog.Ctx(ctx).Err(err).Int64("photo_id", photo.ID).Msg("Failed to copy profile photo")
				return nil
			}
			results[i] = &profilePhoto{
				ID:      strconv.FormatInt(photo.ID, 10),
				MXC:     mxc,
				Date:    photo.Date,
				Width:   info.Width,
				Height:  info.Height,
				Current: ids.MakeAvatarID(photo.ID) == avatarID,
			}
			return nil
		})
	}
	_ = group.Wait()
	transferred := make([]*profilePhoto, 0, len(results))
	for _, result := range results {
		if result != nil {
			transferred = append(transferred, result)
		}
	}
	return transferred
}

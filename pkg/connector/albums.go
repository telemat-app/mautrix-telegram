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
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-telegram/pkg/connector/ids"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
)

const (
	// How long to wait for more messages of an album after the latest one arrived.
	albumFlushDelay = 750 * time.Millisecond
	// Telegram doesn't allow more than 10 items in an album.
	maxAlbumSize = 10
	// How far back to look for the first message of an album when resolving
	// a later album message to the gallery it was merged into.
	albumLookbehind = 20
)

type pendingAlbum struct {
	ctx       context.Context
	groupedID int64
	sender    bridgev2.EventSender
	msgs      []*tg.Message
	timer     *time.Timer
}

// bufferAlbumMessage holds back messages that are part of an album, so that the
// whole album can be bridged as one gallery message once all of it has arrived.
// Any other message in the same chat first flushes a pending album to keep the
// order of messages.
func (tc *TelegramClient) bufferAlbumMessage(ctx context.Context, portalKey networkid.PortalKey, sender bridgev2.EventSender, msg *tg.Message) (bool, error) {
	if !tc.main.Config.AlbumsAsGalleries {
		return false, nil
	}
	if err := tc.flushPendingAlbum(portalKey, msg.GroupedID); err != nil {
		return false, err
	}
	if msg.GroupedID == 0 || msg.Media == nil {
		return false, nil
	}

	tc.albumsLock.Lock()
	// The updates manager can hand over the same message twice, mostly outside channels.
	// Single messages are deduplicated by their ID when they're bridged, but here a repeat would become another photo.
	if _, handled := tc.recentMessageRooms.Get(ids.GetMessageIDFromMessage(msg)); handled {
		tc.albumsLock.Unlock()
		return true, nil
	}
	pending, ok := tc.pendingAlbums[portalKey]
	if ok && slices.ContainsFunc(pending.msgs, func(other *tg.Message) bool { return other.ID == msg.ID }) {
		tc.albumsLock.Unlock()
		return true, nil
	}
	if !ok {
		pending = &pendingAlbum{
			ctx:       context.WithoutCancel(ctx),
			groupedID: msg.GroupedID,
			sender:    sender,
		}
		pending.timer = time.AfterFunc(albumFlushDelay, func() {
			if err := tc.flushPendingAlbum(portalKey, 0); err != nil {
				zerolog.Ctx(pending.ctx).Err(err).Msg("Failed to queue album")
			}
		})
		tc.pendingAlbums[portalKey] = pending
	} else {
		pending.timer.Reset(albumFlushDelay)
	}
	pending.msgs = append(pending.msgs, msg)
	full := len(pending.msgs) >= maxAlbumSize
	tc.albumsLock.Unlock()

	if full {
		return true, tc.flushPendingAlbum(portalKey, 0)
	}
	return true, nil
}

// flushPendingAlbum queues the pending album of the given chat, unless it's
// the album with keepGroupedID.
func (tc *TelegramClient) flushPendingAlbum(portalKey networkid.PortalKey, keepGroupedID int64) error {
	tc.albumsLock.Lock()
	pending, ok := tc.pendingAlbums[portalKey]
	if !ok || (keepGroupedID != 0 && pending.groupedID == keepGroupedID) {
		tc.albumsLock.Unlock()
		return nil
	}
	delete(tc.pendingAlbums, portalKey)
	pending.timer.Stop()
	for _, msg := range pending.msgs {
		tc.recentMessageRooms.Push(ids.GetMessageIDFromMessage(msg), portalKey)
	}
	tc.albumsLock.Unlock()

	slices.SortFunc(pending.msgs, func(a, b *tg.Message) int { return a.ID - b.ID })
	if len(pending.msgs) == 1 {
		return tc.queueNewMessage(pending.ctx, portalKey, pending.sender, pending.msgs[0])
	}
	first := pending.msgs[0]
	res := tc.main.Bridge.QueueRemoteEvent(tc.userLogin, &simplevent.Message[[]*tg.Message]{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventMessage,
			LogContext: func(c zerolog.Context) zerolog.Context {
				return c.
					Int("message_id", first.ID).
					Int("album_size", len(pending.msgs)).
					Str("sender", string(pending.sender.Sender)).
					Bool("is_from_me", pending.sender.IsFromMe)
			},
			Sender:       pending.sender,
			PortalKey:    portalKey,
			CreatePortal: true,
			Timestamp:    time.Unix(int64(first.Date), 0),
			StreamOrder:  int64(first.ID),
		},
		ID:                 ids.GetMessageIDFromMessage(first),
		Data:               pending.msgs,
		ConvertMessageFunc: tc.convertAlbumToMatrix,
	})
	return resultToError(res)
}

// takeAlbum returns the messages starting at messages[i] that belong to the same
// album as it. If messages[i] isn't part of an album, only it is returned.
func takeAlbum(messages []tg.MessageClass, i int) []*tg.Message {
	first, ok := messages[i].(*tg.Message)
	if !ok {
		return nil
	} else if first.GroupedID == 0 {
		return []*tg.Message{first}
	}
	album := []*tg.Message{first}
	for _, next := range messages[i+1:] {
		msg, ok := next.(*tg.Message)
		if !ok || msg.GroupedID != first.GroupedID || len(album) >= maxAlbumSize {
			break
		}
		album = append(album, msg)
	}
	return album
}

func isGalleryItemType(msgType event.MessageType) bool {
	switch msgType {
	case event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile:
		return true
	default:
		return false
	}
}

func albumItemHash(ctx context.Context, msg *tg.Message) []byte {
	hasher := sha256.New()
	hasher.Write([]byte(msg.Message))
	if msg.Media != nil {
		hasher.Write(mediaHashID(ctx, msg.Media))
	}
	return hasher.Sum(nil)
}

// convertAlbumToMatrix converts the messages of a Telegram album into a single
// gallery message (MSC4274). The caption of the album becomes the caption of
// the gallery.
func (tc *TelegramClient) convertAlbumToMatrix(
	ctx context.Context,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	msgs []*tg.Message,
) (*bridgev2.ConvertedMessage, error) {
	log := zerolog.Ctx(ctx).With().Str("conversion_direction", "to_matrix").Logger()
	ctx = log.WithContext(ctx)
	if tc.client == nil {
		return nil, fmt.Errorf("telegram client is nil, we are likely logged out")
	}
	slices.SortFunc(msgs, func(a, b *tg.Message) int { return a.ID - b.ID })
	first := msgs[0]

	gallery := &event.MessageEventContent{MsgType: event.MsgUnstableGallery}
	var captions, captionsHTML, failures []string
	var disappearingSetting *database.DisappearingSetting
	metadata := &MessageMetadata{
		AlbumMessageIDs: make([]int, len(msgs)),
		AlbumItemHashes: make([][]byte, len(msgs)),
	}
	contentHash := sha256.New()
	for i, msg := range msgs {
		metadata.AlbumMessageIDs[i] = msg.ID
		metadata.AlbumItemHashes[i] = albumItemHash(ctx, msg)
		contentHash.Write(metadata.AlbumItemHashes[i])

		if len(msg.Message) > 0 {
			caption := tc.parseBodyAndHTML(ctx, msg.Message, msg.Entities)
			caption.EnsureHasHTML()
			captions = append(captions, caption.Body)
			captionsHTML = append(captionsHTML, caption.FormattedBody)
		}
		part, itemDisappearingSetting, _ := tc.mediaToMatrix(ctx, portal, intent, msg)
		if itemDisappearingSetting != nil {
			disappearingSetting = itemDisappearingSetting
		}
		if part == nil {
			continue
		} else if part.Type != event.EventMessage || !isGalleryItemType(part.Content.MsgType) {
			// Usually a notice saying that the media couldn't be bridged
			failures = append(failures, part.Content.Body)
			continue
		}
		item := part.Content
		item.UnstableGalleryItemType = item.MsgType
		item.MsgType = ""
		if item.FileName == "" {
			item.FileName = item.Body
		}
		gallery.UnstableGalleryItems = append(gallery.UnstableGalleryItems, item)
	}

	captions = append(captions, failures...)
	for _, failure := range failures {
		captionsHTML = append(captionsHTML, event.TextToHTML(failure))
	}
	if len(gallery.UnstableGalleryItems) == 0 {
		gallery.MsgType = event.MsgNotice
	}
	gallery.Body = strings.Join(captions, "\n\n")
	if len(captionsHTML) > 0 {
		gallery.Format = event.FormatHTML
		gallery.FormattedBody = strings.Join(captionsHTML, "<br><br>")
	}
	metadata.ContentHash = contentHash.Sum(nil)

	cm := &bridgev2.ConvertedMessage{
		Parts: []*bridgev2.ConvertedMessagePart{{
			Type:       event.EventMessage,
			Content:    gallery,
			DBMetadata: metadata,
		}},
	}
	if disappearingSetting != nil {
		cm.Disappear = *disappearingSetting
	}
	perMessageProfile, err := tc.getPerMessageProfile(ctx, portal, first)
	if err != nil {
		return nil, err
	} else if perMessageProfile != nil {
		gallery.BeeperPerMessageProfile = perMessageProfile
		gallery.AddPerMessageProfileFallback()
	}
	if fwd, isForwarded := first.GetFwdFrom(); isForwarded {
		if err = tc.addForwardHeader(ctx, cm.Parts[0], fwd); err != nil {
			return nil, fmt.Errorf("failed to add forward header: %w", err)
		}
	}
	if err = tc.finalizeConvertedMessage(ctx, cm, first, portal, disappearingSetting); err != nil {
		return nil, err
	}
	return cm, nil
}

// convertAlbumEdit rebuilds a gallery after one of the messages of its album
// was edited on Telegram.
func (tc *TelegramClient) convertAlbumEdit(
	ctx context.Context,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	existing *database.Message,
	edited *tg.Message,
) (*bridgev2.ConvertedEdit, error) {
	metadata := existing.Metadata.(*MessageMetadata)
	idx := slices.Index(metadata.AlbumMessageIDs, edited.ID)
	if idx < 0 {
		return nil, fmt.Errorf("%w (edited message isn't part of the album)", bridgev2.ErrIgnoringRemoteEvent)
	} else if idx < len(metadata.AlbumItemHashes) && bytes.Equal(metadata.AlbumItemHashes[idx], albumItemHash(ctx, edited)) {
		return nil, fmt.Errorf("%w (content hash didn't change)", bridgev2.ErrIgnoringRemoteEvent)
	}
	msgs, err := tc.getMessagesByID(ctx, portal.ID, metadata.AlbumMessageIDs)
	if err != nil {
		return nil, err
	}
	for i, msg := range msgs {
		if msg.ID == edited.ID {
			msgs[i] = edited
		}
	}
	if len(msgs) == 0 {
		return nil, fmt.Errorf("%w (album messages no longer exist)", bridgev2.ErrIgnoringRemoteEvent)
	}
	converted, err := tc.convertAlbumToMatrix(ctx, portal, intent, msgs)
	if err != nil {
		return nil, err
	}
	editPart := converted.Parts[0].ToEditPart(existing)
	if edited.EditHide {
		if editPart.TopLevelExtra == nil {
			editPart.TopLevelExtra = make(map[string]any)
		}
		editPart.TopLevelExtra["com.beeper.dont_render_edited"] = true
	}
	return &bridgev2.ConvertedEdit{
		ModifiedParts: []*bridgev2.ConvertedEditPart{editPart},
	}, nil
}

// resolveAlbumMessageID returns the ID of the bridged message that the given
// Telegram message is part of: the gallery its album was merged into, or the
// message itself.
func (tc *TelegramClient) resolveAlbumMessageID(ctx context.Context, chat any, msgID int) networkid.MessageID {
	direct := ids.MakeMessageID(chat, msgID)
	if !tc.main.Config.AlbumsAsGalleries {
		return direct
	} else if msg, err := tc.main.Bridge.DB.Message.GetFirstPartByID(ctx, tc.loginID, direct); err != nil || msg != nil {
		return direct
	}
	for candidate := msgID - 1; candidate > 0 && candidate >= msgID-albumLookbehind; candidate-- {
		candidateID := ids.MakeMessageID(chat, candidate)
		msg, err := tc.main.Bridge.DB.Message.GetFirstPartByID(ctx, tc.loginID, candidateID)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to look up message while resolving album")
			return direct
		} else if msg == nil {
			continue
		} else if metadata, ok := msg.Metadata.(*MessageMetadata); ok && slices.Contains(metadata.AlbumMessageIDs, msgID) {
			return candidateID
		}
	}
	return direct
}

// getMessagesByID fetches the given messages of a chat. Deleted messages are left out.
func (tc *TelegramClient) getMessagesByID(ctx context.Context, portalID networkid.PortalID, msgIDs []int) ([]*tg.Message, error) {
	peerType, peerID, _, err := ids.ParsePortalID(portalID)
	if err != nil {
		return nil, err
	}
	inputIDs := make([]tg.InputMessageClass, len(msgIDs))
	for i, msgID := range msgIDs {
		inputIDs[i] = &tg.InputMessageID{ID: msgID}
	}
	messages, err := APICallWithUpdates(ctx, tc, func() (tg.ModifiedMessagesMessages, error) {
		var m tg.MessagesMessagesClass
		var err error
		switch peerType {
		case ids.PeerTypeUser, ids.PeerTypeChat:
			m, err = tc.client.API().MessagesGetMessages(ctx, inputIDs)
		case ids.PeerTypeChannel:
			var accessHash int64
			accessHash, err = tc.ScopedStore.GetAccessHash(ctx, ids.PeerTypeChannel, peerID)
			if err != nil {
				return nil, fmt.Errorf("failed to get channel access hash: %w", err)
			}
			m, err = tc.client.API().ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
				Channel: &tg.InputChannel{ChannelID: peerID, AccessHash: accessHash},
				ID:      inputIDs,
			})
		default:
			return nil, fmt.Errorf("unknown peer type %s", peerType)
		}
		if err != nil {
			return nil, err
		} else if messages, ok := m.(tg.ModifiedMessagesMessages); !ok {
			return nil, fmt.Errorf("unsupported messages type %T", m)
		} else {
			return messages, nil
		}
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get messages: %w", err)
	}
	var result []*tg.Message
	for _, rawMsg := range messages.GetMessages() {
		if msg, ok := rawMsg.(*tg.Message); ok {
			result = append(result, msg)
		}
	}
	return result, nil
}

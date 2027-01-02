package connector

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tgerr"
)

// Photos and videos sent together in Telemat are messages of their own, each marked with the album it's in and how many
// there are (app.telemat.album, see docs/FORMAT.md in telemat-app/telemat-server). Telegram takes an album in one
// request, so they're uploaded as they come, and sent once all are there.

const (
	outgoingAlbumField = "app.telemat.album"
	// What's there is sent after this long without another item, for those that never come.
	outgoingAlbumTimeout = 20 * time.Second
	// The longest the numbers of an album are kept.
	outgoingAlbumKeepTime = 6 * time.Hour
)

type outgoingAlbumKey struct {
	portal networkid.PortalKey
	id     string
}

// albumSlot is an item's place: in which of the Telegram albums that one album becomes.
type albumSlot struct {
	group *albumGroup
	index int
}

func (slot albumSlot) isInAlbum() bool {
	return slot.group != nil
}

type albumItem struct {
	msg        *bridgev2.MatrixMessage
	peer       tg.InputPeerClass
	replyTo    tg.InputReplyToClass
	contentURI id.ContentURIString
	media      tg.InputSingleMedia
}

// albumGroup is what becomes one album on Telegram.
type albumGroup struct {
	lock sync.Mutex
	// How many items are still to come.
	missing int
	items   map[int]albumItem
	isSent  bool
	timer   *time.Timer
}

type outgoingAlbum struct {
	total     int
	taken     int
	groups    []*albumGroup
	startedAt time.Time
}

// outgoingAlbums has the albums whose items are coming in.
type outgoingAlbums struct {
	lock   sync.Mutex
	albums map[outgoingAlbumKey]*outgoingAlbum
}

// albumOf reads the album of a message being sent, if it's in one.
func albumOf(evt *event.Event) (id string, total int) {
	if evt == nil {
		return
	}
	album, _ := evt.Content.Raw[outgoingAlbumField].(map[string]any)
	id, _ = album["id"].(string)
	images, _ := album["images"].(float64)
	videos, _ := album["videos"].(float64)
	if id == "" || images < 0 || videos < 0 || images+videos < 2 || images+videos > 100 {
		return "", 0
	}
	return id, int(images + videos)
}

// take gives a message its place in its album; none when it's sent on its own.
func (oa *outgoingAlbums) take(portal networkid.PortalKey, evt *event.Event) albumSlot {
	albumID, total := albumOf(evt)
	if albumID == "" {
		return albumSlot{}
	}
	oa.lock.Lock()
	defer oa.lock.Unlock()
	for key, album := range oa.albums {
		if time.Since(album.startedAt) > outgoingAlbumKeepTime {
			delete(oa.albums, key)
		}
	}
	key := outgoingAlbumKey{portal, albumID}
	album, ok := oa.albums[key]
	if !ok {
		album = &outgoingAlbum{total: total, startedAt: time.Now()}
		for left := total; left > 0; left -= maxAlbumSize {
			album.groups = append(album.groups, &albumGroup{missing: min(left, maxAlbumSize), items: make(map[int]albumItem)})
		}
		if oa.albums == nil {
			oa.albums = make(map[outgoingAlbumKey]*outgoingAlbum)
		}
		oa.albums[key] = album
	}
	index := album.taken
	album.taken++
	// More than there were to be, or one left over: an album of one isn't an album.
	if index >= album.total || min(album.total-index/maxAlbumSize*maxAlbumSize, maxAlbumSize) < 2 {
		return albumSlot{}
	}
	return albumSlot{album.groups[index/maxAlbumSize], index % maxAlbumSize}
}

// add puts an item, or with nil only its absence, in its group. It returns the items to send when it was the last one.
func (group *albumGroup) add(index int, item *albumItem, onTimeout func()) []albumItem {
	group.lock.Lock()
	defer group.lock.Unlock()
	if item != nil {
		group.items[index] = *item
	}
	group.missing--
	if group.timer != nil {
		group.timer.Stop()
	}
	if group.missing <= 0 || group.isSent {
		return group.unlockedTake()
	}
	group.timer = time.AfterFunc(outgoingAlbumTimeout, onTimeout)
	return nil
}

// takeAll returns what has come so far, once.
func (group *albumGroup) takeAll() []albumItem {
	group.lock.Lock()
	defer group.lock.Unlock()
	return group.unlockedTake()
}

func (group *albumGroup) unlockedTake() []albumItem {
	group.isSent = true
	items := make([]albumItem, 0, len(group.items))
	for i := range maxAlbumSize {
		if item, ok := group.items[i]; ok {
			items = append(items, item)
		}
	}
	clear(group.items)
	return items
}

func (tc *TelegramClient) addToAlbum(ctx context.Context, slot albumSlot, item albumItem) {
	tc.updateAlbum(ctx, slot, &item)
}

// skipInAlbum has the others not wait for an item that failed.
func (tc *TelegramClient) skipInAlbum(ctx context.Context, slot albumSlot) {
	tc.updateAlbum(ctx, slot, nil)
}

func (tc *TelegramClient) updateAlbum(ctx context.Context, slot albumSlot, item *albumItem) {
	ctx = context.WithoutCancel(ctx)
	items := slot.group.add(slot.index, item, func() {
		items := slot.group.takeAll()
		zerolog.Ctx(ctx).Warn().Int("items", len(items)).Msg("Not all items of the album came, sending it without them")
		tc.sendAlbum(ctx, items)
	})
	tc.sendAlbum(ctx, items)
}

// finishUpload turns an uploaded file into a photo or video Telegram knows, as albums take only those.
func (tc *TelegramClient) finishUpload(ctx context.Context, peer tg.InputPeerClass, media tg.InputMediaClass) (tg.InputMediaClass, error) {
	switch media.(type) {
	case *tg.InputMediaUploadedPhoto, *tg.InputMediaUploadedDocument:
	default:
		return media, nil
	}
	uploaded, err := tc.client.API().MessagesUploadMedia(ctx, &tg.MessagesUploadMediaRequest{Peer: peer, Media: media})
	if err != nil {
		return nil, err
	}
	switch uploaded := uploaded.(type) {
	case *tg.MessageMediaPhoto:
		if photo, ok := uploaded.Photo.(*tg.Photo); ok {
			return &tg.InputMediaPhoto{ID: photo.AsInput()}, nil
		}
	case *tg.MessageMediaDocument:
		if document, ok := uploaded.Document.(*tg.Document); ok {
			return &tg.InputMediaDocument{ID: document.AsInput()}, nil
		}
	}
	return nil, fmt.Errorf("unexpected uploaded media %T", uploaded)
}

func (tc *TelegramClient) sendAlbum(ctx context.Context, items []albumItem) {
	if len(items) == 0 {
		return
	}
	if len(items) > 1 {
		request := &tg.MessagesSendMultiMediaRequest{Peer: items[0].peer}
		for _, item := range items {
			request.MultiMedia = append(request.MultiMedia, item.media)
			// The reply is with the last one.
			if item.replyTo != nil {
				request.ReplyTo = item.replyTo
			}
		}
		updates, err := tc.client.API().MessagesSendMultiMedia(ctx, request)
		if err == nil {
			for _, item := range items {
				resp, _, err := tc.makeSendResponse(ctx, item.msg.Portal, updatesOf(updates, item.media.RandomID), item.media.RandomID, item.msg.Content.Body, item.contentURI)
				item.msg.FinishPending(ctx, resp, err)
			}
			return
		} else if _, isRefused := tgerr.As(err); !isRefused {
			// It may have arrived.
			for _, item := range items {
				item.msg.FinishPending(ctx, nil, tc.humaniseSendError(err))
			}
			return
		}
		zerolog.Ctx(ctx).Err(err).Msg("Telegram didn't take the album, sending its items separately")
	}
	for _, item := range items {
		updates, err := tc.client.API().MessagesSendMedia(ctx, &tg.MessagesSendMediaRequest{
			Peer:     item.peer,
			Message:  item.media.Message,
			Entities: item.media.Entities,
			Media:    item.media.Media,
			ReplyTo:  item.replyTo,
			RandomID: item.media.RandomID,
		})
		if err != nil {
			item.msg.FinishPending(ctx, nil, tc.humaniseSendError(err))
			continue
		}
		resp, _, err := tc.makeSendResponse(ctx, item.msg.Portal, updates, item.media.RandomID, item.msg.Content.Body, item.contentURI)
		item.msg.FinishPending(ctx, resp, err)
	}
}

// updatesOf has only what the answer to an album says of one of its items, as if that had been sent alone.
func updatesOf(all tg.UpdatesClass, randomID int64) tg.UpdatesClass {
	updates, ok := all.(*tg.Updates)
	if !ok {
		return all
	}
	messageID := 0
	for _, update := range updates.Updates {
		if update, ok := update.(*tg.UpdateMessageID); ok && update.RandomID == randomID {
			messageID = update.ID
		}
	}
	own := &tg.Updates{Users: updates.Users, Chats: updates.Chats, Date: updates.Date, Seq: updates.Seq}
	for _, update := range updates.Updates {
		var id int
		switch update := update.(type) {
		case *tg.UpdateMessageID:
			id = update.ID
		case *tg.UpdateNewMessage:
			id = update.Message.GetID()
		case *tg.UpdateNewChannelMessage:
			id = update.Message.GetID()
		}
		if id != 0 && id == messageID {
			own.Updates = append(own.Updates, update)
		}
	}
	return own
}

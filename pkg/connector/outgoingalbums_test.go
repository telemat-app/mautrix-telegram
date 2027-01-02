package connector

import (
	"fmt"
	"testing"

	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
)

func albumEvent(albumID string, images, videos int) *event.Event {
	return &event.Event{Content: event.Content{Raw: map[string]any{
		outgoingAlbumField: map[string]any{"id": albumID, "images": float64(images), "videos": float64(videos)},
	}}}
}

func itemWithID(randomID int64) *albumItem {
	return &albumItem{media: tg.InputSingleMedia{RandomID: randomID}}
}

func randomIDs(items []albumItem) (ids []int64) {
	for _, item := range items {
		ids = append(ids, item.media.RandomID)
	}
	return
}

func expect(t *testing.T, what string, found, expected any) {
	t.Helper()
	if fmt.Sprint(found) != fmt.Sprint(expected) {
		t.Errorf("%s: %v instead of %v", what, found, expected)
	}
}

func TestAlbumIsSentOnceAllItemsAreThere(t *testing.T) {
	var albums outgoingAlbums
	portal := networkid.PortalKey{ID: "user:1"}
	first, second, third := albums.take(portal, albumEvent("a", 2, 1)), albums.take(portal, albumEvent("a", 2, 1)), albums.take(portal, albumEvent("a", 2, 1))
	never := func() { t.Error("timed out") }
	expect(t, "after one", first.group.add(first.index, itemWithID(1), never), []albumItem(nil))
	expect(t, "after two", second.group.add(second.index, itemWithID(2), never), []albumItem(nil))
	expect(t, "after all", randomIDs(third.group.add(third.index, itemWithID(3), never)), []int64{1, 2, 3})
	expect(t, "sent twice", third.group.takeAll(), []albumItem{})
	expect(t, "one too many", albums.take(portal, albumEvent("a", 2, 1)).isInAlbum(), false)
}

func TestAlbumDoesNotWaitForFailedItems(t *testing.T) {
	var albums outgoingAlbums
	portal := networkid.PortalKey{ID: "user:1"}
	first, second := albums.take(portal, albumEvent("a", 2, 0)), albums.take(portal, albumEvent("a", 2, 0))
	first.group.add(first.index, nil, func() {})
	expect(t, "without the first", randomIDs(second.group.add(second.index, itemWithID(2), func() {})), []int64{2})
}

func TestLateItemIsSentAfterTheTimeout(t *testing.T) {
	var albums outgoingAlbums
	portal := networkid.PortalKey{ID: "user:1"}
	first, second := albums.take(portal, albumEvent("a", 3, 0)), albums.take(portal, albumEvent("a", 3, 0))
	first.group.add(first.index, itemWithID(1), func() {})
	expect(t, "at the timeout", randomIDs(first.group.takeAll()), []int64{1})
	expect(t, "late", randomIDs(second.group.add(second.index, itemWithID(2), func() {})), []int64{2})
}

func TestLargeAlbumsAreSplit(t *testing.T) {
	var albums outgoingAlbums
	portal := networkid.PortalKey{ID: "user:1"}
	groups := map[*albumGroup]int{}
	alone := 0
	for range 21 {
		if slot := albums.take(portal, albumEvent("a", 21, 0)); slot.isInAlbum() {
			groups[slot.group]++
		} else {
			alone++
		}
	}
	expect(t, "groups", len(groups), 2)
	for _, size := range groups {
		expect(t, "size", size, 10)
	}
	expect(t, "left over", alone, 1)
}

func TestWhatIsNotAnAlbum(t *testing.T) {
	var albums outgoingAlbums
	portal := networkid.PortalKey{ID: "user:1"}
	for _, evt := range []*event.Event{nil, {}, albumEvent("a", 1, 0), albumEvent("", 3, 0), albumEvent("a", -1, 5), albumEvent("a", 200, 0)} {
		expect(t, "in an album", albums.take(portal, evt).isInAlbum(), false)
	}
}

func TestUpdatesOfOneItem(t *testing.T) {
	message := func(id int) *tg.UpdateNewMessage { return &tg.UpdateNewMessage{Message: &tg.Message{ID: id}} }
	own := updatesOf(&tg.Updates{Updates: []tg.UpdateClass{
		&tg.UpdateMessageID{ID: 7, RandomID: 70}, &tg.UpdateMessageID{ID: 8, RandomID: 80}, message(7), message(8), &tg.UpdateReadHistoryInbox{},
	}}, 80).(*tg.Updates)
	expect(t, "updates", len(own.Updates), 2)
	expect(t, "ID", own.Updates[0].(*tg.UpdateMessageID).ID, 8)
	expect(t, "message", own.Updates[1].(*tg.UpdateNewMessage).Message.GetID(), 8)
}

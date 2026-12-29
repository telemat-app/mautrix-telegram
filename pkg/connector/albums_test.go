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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/exsync"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-telegram/pkg/connector/ids"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
)

func TestBufferAlbumMessage_SkipsRepeats(t *testing.T) {
	tc := &TelegramClient{
		main:               &TelegramConnector{Config: TelegramConfig{AlbumsAsGalleries: true}},
		pendingAlbums:      make(map[networkid.PortalKey]*pendingAlbum),
		recentMessageRooms: exsync.NewRingBuffer[networkid.MessageID, networkid.PortalKey](32),
	}
	portalKey := networkid.PortalKey{ID: "chat:1"}
	photo := func(id int) *tg.Message {
		return &tg.Message{ID: id, PeerID: &tg.PeerChat{ChatID: 1}, GroupedID: 5, Media: &tg.MessageMediaPhoto{}}
	}
	// A photo of the same album that was already bridged.
	tc.recentMessageRooms.Push(ids.GetMessageIDFromMessage(photo(9)), portalKey)

	for _, id := range []int{10, 11, 9, 10, 11, 12, 12} {
		buffered, err := tc.bufferAlbumMessage(context.Background(), portalKey, bridgev2.EventSender{}, photo(id))
		require.NoError(t, err)
		assert.True(t, buffered)
	}

	tc.albumsLock.Lock()
	defer tc.albumsLock.Unlock()
	pending := tc.pendingAlbums[portalKey]
	require.NotNil(t, pending)
	pending.timer.Stop()
	var got []int
	for _, msg := range pending.msgs {
		got = append(got, msg.ID)
	}
	assert.Equal(t, []int{10, 11, 12}, got)
}

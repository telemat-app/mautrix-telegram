package connector

import (
	"context"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-telegram/pkg/gotd/tg"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"go.mau.fi/mautrix-telegram/pkg/connector/ids"
)

// resyncDialogState brings the read markers of existing portals in line with Telegram on every connect: the dialog sync
// that sets them only runs once, so chats re-created or backfilled later, or read elsewhere while the bridge was down,
// stayed unread on Matrix. A chat read to the end on Telegram is read up to its newest bridged message, whichever
// message that is; one partly read, up to the last message read on Telegram. Mutes that differ from what's known are
// applied too, also after the defaults of a kind of chats changed. No portals are created.
func (tc *TelegramClient) resyncDialogState(ctx context.Context) {
	log := zerolog.Ctx(ctx).With().Str("action", "resync dialog state").Logger()
	ctx = log.WithContext(ctx)
	req := tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: 100}
	var lastCursor networkid.PortalID
	synced := 0
	mutes := make(map[networkid.PortalKey]time.Time)
	userPortals, err := tc.main.Bridge.DB.UserPortal.GetAllForLogin(ctx, tc.userLogin.UserLogin)
	if err != nil {
		log.Err(err).Msg("Failed to get known mutes")
		return
	}
	for _, userPortal := range userPortals {
		mutes[userPortal.Portal] = userPortal.MutedUntil
	}
	for {
		dialogs, err := tc.getDialogs(ctx, &req)
		if err != nil {
			log.Err(err).Msg("Failed to get dialogs")
			return
		}
		dialogList := dialogs.GetDialogs()
		if len(dialogList) == 0 {
			break
		}
		for _, dialogClass := range dialogList {
			dialog, ok := dialogClass.(*tg.Dialog)
			if !ok {
				continue
			}
			portalKey := tc.makePortalKeyFromPeer(dialog.Peer, 0)
			portal, err := tc.main.Bridge.GetExistingPortalByKey(ctx, portalKey)
			if err != nil || portal == nil || portal.MXID == "" {
				continue
			}
			var broadcast bool
			if _, isChannel := dialog.Peer.(*tg.PeerChannel); isChannel {
				meta := portal.Metadata.(*PortalMetadata)
				broadcast = !meta.IsSuperGroup && !meta.IsCommunity
			}
			mutedUntil := tc.getMutedUntil(ctx, notifyScopeForPeer(dialog.Peer, broadcast), dialog.NotifySettings, nil)
			if mutedUntil != nil && mutedUntil.After(time.Now()) != mutes[portalKey].After(time.Now()) {
				if err = tc.queueMutedUntil(portalKey, mutedUntil); err != nil {
					log.Err(err).Str("portal_id", string(portalKey.ID)).Msg("Failed to apply a mute")
				}
			}
			receipt := &simplevent.Receipt{
				EventMeta: simplevent.EventMeta{
					Type:      bridgev2.RemoteEventReadReceipt,
					PortalKey: portalKey,
					Sender:    tc.mySender(),
				},
			}
			if dialog.UnreadCount == 0 && !dialog.UnreadMark {
				receipt.ReadUpTo = time.Now()
			} else if dialog.ReadInboxMaxID > 0 {
				receipt.LastTarget = ids.MakeMessageID(portalKey, dialog.ReadInboxMaxID)
				receipt.ReadUpToStreamOrder = int64(dialog.ReadInboxMaxID)
			} else {
				continue
			}
			if tc.main.Bridge.QueueRemoteEvent(tc.userLogin, receipt).Success {
				synced++
			}
		}
		cursor := tc.dialogToPortalKey(dialogList[len(dialogList)-1]).ID
		if len(dialogList) < req.Limit || cursor == lastCursor {
			break
		}
		lastCursor = cursor
		req.OffsetPeer, _, err = tc.inputPeerForPortalID(ctx, cursor)
		if err != nil {
			log.Err(err).Msg("Failed to get input peer for pagination")
			break
		}
		req.OffsetID, req.OffsetDate = getDialogOffset(dialogList, dialogs.GetMessages())
	}
	log.Info().Int("portals", synced).Msg("Resynced read state and mutes from Telegram")
}

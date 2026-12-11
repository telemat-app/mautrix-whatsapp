package connector

import (
	"context"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

const kvGroupTopicsSynced database.Key = "seva_group_topics_synced"

// syncMissingGroupTopics fetches the description of every bridged group that has none, once: portals created
// from history sync can miss it, and the bridge otherwise only updates it when someone changes it.
func (wa *WhatsAppClient) syncMissingGroupTopics(ctx context.Context) {
	if wa.Main.Bridge.DB.KV.Get(ctx, kvGroupTopicsSynced) == "1" {
		return
	}
	log := zerolog.Ctx(ctx).With().Str("action", "sync missing group topics").Logger()
	rows, err := wa.Main.Bridge.DB.Query(ctx,
		"SELECT id FROM portal WHERE bridge_id=$1 AND mxid IS NOT NULL AND id LIKE '%@g.us' AND topic=''",
		wa.Main.Bridge.ID)
	if err != nil {
		log.Err(err).Msg("Failed to list groups")
		return
	}
	var ids []networkid.PortalID
	for rows.Next() {
		var id networkid.PortalID
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	_ = rows.Close()
	updated := 0
	for _, id := range ids {
		jid, err := waid.ParsePortalID(id)
		if err != nil {
			continue
		}
		info, err := wa.Client.GetGroupInfo(ctx, jid)
		if err != nil {
			log.Warn().Err(err).Str("portal_id", string(id)).Msg("Failed to get group info")
			continue
		}
		log.Debug().Str("portal_id", string(id)).Int("topic_length", len(info.Topic)).Msg("Fetched group description")
		if info.Topic == "" {
			continue
		}
		portal, err := wa.Main.Bridge.GetExistingPortalByKey(ctx, wa.makeWAPortalKey(jid))
		if err != nil || portal == nil {
			continue
		}
		portal.UpdateInfo(ctx, &bridgev2.ChatInfo{Topic: ptr.Ptr(info.Topic)}, wa.UserLogin, nil, time.Time{})
		updated++
		time.Sleep(time.Second)
	}
	wa.Main.Bridge.DB.KV.Set(ctx, kvGroupTopicsSynced, "1")
	log.Info().Int("groups", len(ids)).Int("updated", updated).Msg("Synced missing group descriptions")
}

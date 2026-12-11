package connector

import (
	"context"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

const kvGhostNameTemplate database.Key = "seva_displayname_template"

// renameGhostsForNewTemplate gives every known WhatsApp user the name the displayname template makes now, once
// after the template changes: the bridge otherwise only renames people when their profile changes.
func (wa *WhatsAppClient) renameGhostsForNewTemplate(ctx context.Context) {
	template := wa.Main.Config.DisplaynameTemplate
	if wa.Main.Bridge.DB.KV.Get(ctx, kvGhostNameTemplate) == template {
		return
	}
	log := zerolog.Ctx(ctx).With().Str("action", "rename ghosts for new template").Logger()
	rows, err := wa.Main.Bridge.DB.Query(ctx, "SELECT id FROM ghost WHERE bridge_id=$1", wa.Main.Bridge.ID)
	if err != nil {
		log.Err(err).Msg("Failed to list ghosts")
		return
	}
	var ids []networkid.UserID
	for rows.Next() {
		var id networkid.UserID
		if rows.Scan(&id) == nil {
			ids = append(ids, id)
		}
	}
	_ = rows.Close()
	renamed := 0
	for _, id := range ids {
		jid := waid.ParseUserID(id)
		if jid.IsEmpty() {
			continue
		}
		ghost, err := wa.Main.Bridge.GetGhostByID(ctx, id)
		if err != nil || ghost == nil {
			continue
		}
		info, err := wa.getUserInfo(ctx, jid, "", false)
		if err != nil || info == nil || info.Name == nil || *info.Name == ghost.Name {
			continue
		}
		ghost.UpdateInfo(ctx, &bridgev2.UserInfo{Name: info.Name})
		renamed++
	}
	wa.Main.Bridge.DB.KV.Set(ctx, kvGhostNameTemplate, template)
	log.Info().Int("ghosts", len(ids)).Int("renamed", renamed).Msg("Renamed ghosts for the new displayname template")
}

package connector

import (
	"context"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
)

// learnHistoryPushName saves the name a sender set for themselves on WhatsApp, which messages from the history carry
// like new ones, for the people the bridge has no name for: whatsmeow only saves it from new messages, so people who
// haven't written since the login would only show as their number. Returns whether a name was learned.
func (wa *WhatsAppClient) learnHistoryPushName(ctx context.Context, info *types.MessageInfo) bool {
	if info.IsFromMe || info.PushName == "" || info.PushName == "-" || wa.Client == nil || wa.Client.Store.Contacts == nil {
		return false
	}
	sender := info.Sender.ToNonAD()
	if sender.Server != types.DefaultUserServer && sender.Server != types.HiddenUserServer {
		return false
	}
	contact, err := wa.Client.Store.Contacts.GetContact(ctx, sender)
	if err != nil || contact.PushName != "" {
		return false
	}
	if _, _, err = wa.Client.Store.Contacts.PutPushName(ctx, sender, info.PushName); err != nil {
		zerolog.Ctx(ctx).Warn().Err(err).Stringer("jid", sender).Msg("Failed to save push name from history")
		return false
	}
	alt := info.SenderAlt.ToNonAD()
	if alt.IsEmpty() {
		alt, _ = wa.Client.Store.GetAltJID(ctx, sender)
	}
	if !alt.IsEmpty() {
		_, _, _ = wa.Client.Store.Contacts.PutPushName(ctx, alt, info.PushName)
	}
	go wa.syncGhost(sender, "push name from history", nil)
	return true
}

// learnStoredHistoryPushNames learns the names of the senders of the history messages stored so far.
func (wa *WhatsAppClient) learnStoredHistoryPushNames(ctx context.Context) {
	messages, err := wa.Main.DB.Message.GetAll(ctx, wa.UserLogin.ID)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to get stored history messages to learn push names")
		return
	}
	learned := 0
	for _, msg := range messages {
		chat, err := types.ParseJID(msg.GetKey().GetRemoteJID())
		if err != nil {
			continue
		}
		evt, err := wa.Client.ParseWebMessage(chat, msg)
		if err == nil && wa.learnHistoryPushName(ctx, &evt.Info) {
			learned++
		}
	}
	zerolog.Ctx(ctx).Info().Int("messages", len(messages)).Int("learned", learned).Msg("Learned push names from stored history")
}

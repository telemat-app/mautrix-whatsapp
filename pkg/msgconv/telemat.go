package msgconv

import (
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/whatsmeow/proto/waE2E"
)

// Telemat's structured data on bridged events, which its apps read instead of the message text.
// See docs/FORMAT.md in telemat-app/telemat-server.
const (
	TelematCallField       = "app.telemat.call"
	TelematNotBridgedField = "app.telemat.not_bridged"
	TelematAlbumField      = "app.telemat.album"
)

// TelematCall describes a call: state is "ringing", "ended", "missed" or "declined".
func TelematCall(video bool, state string) map[string]any {
	return map[string]any{"video": video, "state": state}
}

// TelematNotBridged describes media the bridge couldn't bring over, from its type description ("photo",
// "video attachment"...). pending is whether the bridge will ask the phone for it again.
func TelematNotBridged(typeDescription string, pending bool, caption string) map[string]any {
	data := map[string]any{"media": telematMediaKind(typeDescription), "pending": pending}
	if caption != "" {
		data["caption"] = caption
	}
	return data
}

func telematMediaKind(typeDescription string) string {
	switch {
	case strings.HasPrefix(typeDescription, "photo"), strings.HasPrefix(typeDescription, "image"),
		strings.HasPrefix(typeDescription, "gif"):
		return "image"
	case strings.HasPrefix(typeDescription, "video"):
		return "video"
	case strings.HasPrefix(typeDescription, "sticker"):
		return "sticker"
	case strings.HasPrefix(typeDescription, "voice"):
		return "voice"
	case strings.HasPrefix(typeDescription, "audio"):
		return "audio"
	case strings.HasPrefix(typeDescription, "file"), strings.HasPrefix(typeDescription, "document"):
		return "file"
	default:
		return "media"
	}
}

// CircleVideoField marks a round video, a video message on WhatsApp (MSC4546; Telegram's video notes too).
const CircleVideoField = "org.interferolog.circle"

// markCircleVideo marks a converted WhatsApp video message (PTV) as a round video.
func markCircleVideo(part *bridgev2.ConvertedMessagePart) {
	if part == nil || part.Content == nil || part.Content.MsgType != event.MsgVideo {
		return
	}
	if part.Extra == nil {
		part.Extra = map[string]any{}
	}
	part.Extra[CircleVideoField] = true
}

func isCircleVideo(evt *event.Event) bool {
	if evt == nil || evt.Content.Raw == nil {
		return false
	}
	circle, _ := evt.Content.Raw[CircleVideoField].(bool)
	return circle
}

// markAlbumItem marks a photo or video sent as part of a WhatsApp album with the album's ID, for apps to show the album
// together whatever comes between its items.
func markAlbumItem(part *bridgev2.ConvertedMessagePart, msg *waE2E.Message) {
	assoc := msg.GetMessageContextInfo().GetMessageAssociation()
	if part == nil || assoc.GetAssociationType() != waE2E.MessageAssociation_MEDIA_ALBUM || assoc.GetParentMessageKey().GetID() == "" {
		return
	}
	if part.Extra == nil {
		part.Extra = map[string]any{}
	}
	part.Extra[TelematAlbumField] = map[string]any{"id": assoc.GetParentMessageKey().GetID()}
}

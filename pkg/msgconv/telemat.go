package msgconv

import "strings"

// Telemat's structured data on bridged events, which its apps read instead of the message text.
// See docs/FORMAT.md in telemat-app/telemat-server.
const (
	TelematCallField       = "app.telemat.call"
	TelematNotBridgedField = "app.telemat.not_bridged"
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

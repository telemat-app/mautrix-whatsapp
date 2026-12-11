package connector

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/msgconv"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// Media the phone can no longer re-upload, but still has a copy of in its WhatsApp folder: the user's app finds the
// copies by the SHA-256 WhatsApp keeps of every file, uploads them to the homeserver, and the bridge puts them in
// place of the "not bridged" notice.
//
//	GET  /_matrix/provision/v3/seva/missing-media  -> {"media": [{"sha256", "kind", "size", "mime_type"}]}
//	POST /_matrix/provision/v3/seva/local-media    {"sha256", "mxc"} -> {"replaced": n}

type missingMedia struct {
	SHA256   string `json:"sha256"`
	Kind     string `json:"kind"`
	Size     uint64 `json:"size"`
	MimeType string `json:"mime_type,omitempty"`
}

type reqLocalMedia struct {
	SHA256 string              `json:"sha256"`
	MXC    id.ContentURIString `json:"mxc"`
}

const missingMediaCondition = "bridge_id=$1 AND metadata->>'error'='media_not_found' AND metadata->'media_meta'->'whatsapp_media'->>'sha256' IS NOT NULL"

func (wa *WhatsAppConnector) registerLocalMediaRoutes() {
	provConn, ok := wa.Bridge.Matrix.(bridgev2.MatrixConnectorWithProvisioning)
	if !ok {
		return
	}
	prov := provConn.GetProvisioning()
	if prov == nil {
		return
	}
	prov.GetRouter().HandleFunc("GET /v3/seva/missing-media", wa.getMissingMedia)
	prov.GetRouter().HandleFunc("POST /v3/seva/local-media", func(w http.ResponseWriter, r *http.Request) {
		wa.postLocalMedia(w, r, prov)
	})
}

func (wa *WhatsAppConnector) getMissingMedia(w http.ResponseWriter, r *http.Request) {
	rows, err := wa.Bridge.DB.Query(r.Context(), `
		SELECT DISTINCT ON (sha) sha, kind, size, mime FROM (
			SELECT metadata->'media_meta'->'whatsapp_media'->>'sha256' AS sha,
			       coalesce(metadata->'media_meta'->>'type_description', '') AS kind,
			       coalesce((metadata->'media_meta'->'whatsapp_media'->>'length')::bigint, 0) AS size,
			       coalesce(metadata->'media_meta'->'whatsapp_media'->>'mime_type', '') AS mime
			FROM message WHERE `+missingMediaCondition+`
		) m`, wa.Bridge.ID)
	if err != nil {
		mautrix.MUnknown.WithMessage("Failed to list missing media").Write(w)
		return
	}
	defer rows.Close()
	media := make([]missingMedia, 0)
	for rows.Next() {
		var item missingMedia
		if rows.Scan(&item.SHA256, &item.Kind, &item.Size, &item.MimeType) == nil {
			media = append(media, item)
		}
	}
	exhttp.WriteJSONResponse(w, http.StatusOK, map[string]any{"media": media})
}

func (wa *WhatsAppConnector) postLocalMedia(w http.ResponseWriter, r *http.Request, prov bridgev2.IProvisioningAPI) {
	var req reqLocalMedia
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SHA256 == "" || req.MXC == "" {
		mautrix.MBadJSON.WithMessage("Send sha256 and mxc").Write(w)
		return
	}
	login := prov.GetLoginForRequest(w, r)
	if login == nil {
		return
	}
	client, ok := login.Client.(*WhatsAppClient)
	if !ok {
		mautrix.MUnknown.WithMessage("Not a WhatsApp login").Write(w)
		return
	}
	ctx := r.Context()
	log := zerolog.Ctx(ctx).With().Str("action", "replace with local media").Str("sha256", req.SHA256).Logger()
	data, err := wa.Bridge.Bot.DownloadMedia(ctx, req.MXC, nil)
	if err != nil {
		mautrix.MNotFound.WithMessage("Failed to download the uploaded file").Write(w)
		return
	}
	hash := sha256.Sum256(data)
	if base64.StdEncoding.EncodeToString(hash[:]) != req.SHA256 {
		mautrix.MInvalidParam.WithMessage("The file doesn't match the hash").Write(w)
		return
	}
	rows, err := wa.Bridge.DB.Query(ctx,
		"SELECT id FROM message WHERE "+missingMediaCondition+" AND metadata->'media_meta'->'whatsapp_media'->>'sha256'=$2",
		wa.Bridge.ID, req.SHA256)
	if err != nil {
		mautrix.MUnknown.WithMessage("Failed to find messages").Write(w)
		return
	}
	var ids []networkid.MessageID
	for rows.Next() {
		var msgID networkid.MessageID
		if rows.Scan(&msgID) == nil {
			ids = append(ids, msgID)
		}
	}
	_ = rows.Close()
	replaced := 0
	for _, msgID := range ids {
		parts, err := wa.Bridge.DB.Message.GetAllPartsByID(ctx, login.ID, msgID)
		if err != nil || len(parts) == 0 {
			continue
		}
		res := login.QueueRemoteEvent(&WALocalMedia{
			wa:       client,
			existing: parts,
			url:      req.MXC,
			size:     len(data),
		})
		if res.Success {
			replaced++
		}
	}
	log.Info().Int("messages", len(ids)).Int("replaced", replaced).Msg("Replaced missing media with the phone's copy")
	exhttp.WriteJSONResponse(w, http.StatusOK, map[string]any{"replaced": replaced})
}

// WALocalMedia is an edit of a "not bridged" notice into the media, from a copy the user uploaded.
type WALocalMedia struct {
	wa       *WhatsAppClient
	existing []*database.Message
	url      id.ContentURIString
	size     int
}

var (
	_ bridgev2.RemoteEdit                  = (*WALocalMedia)(nil)
	_ bridgev2.RemoteEventWithBundledParts = (*WALocalMedia)(nil)
	_ bridgev2.RemoteEventWithTimestamp    = (*WALocalMedia)(nil)
)

func (evt *WALocalMedia) GetType() bridgev2.RemoteEventType {
	return bridgev2.RemoteEventEdit
}

func (evt *WALocalMedia) GetPortalKey() networkid.PortalKey {
	return evt.existing[0].Room
}

func (evt *WALocalMedia) AddLogContext(c zerolog.Context) zerolog.Context {
	return c.Str("message_id", string(evt.existing[0].ID)).Str("wa_event_type", "local media")
}

func (evt *WALocalMedia) GetSender() bridgev2.EventSender {
	return bridgev2.EventSender{Sender: evt.existing[0].SenderID, ForceEditOrigSender: true}
}

func (evt *WALocalMedia) GetTargetMessage() networkid.MessageID {
	return evt.existing[0].ID
}

func (evt *WALocalMedia) GetTargetDBMessage() []*database.Message {
	return evt.existing
}

// GetTimestamp is the original message's, so putting the media in place doesn't make the chat recent.
func (evt *WALocalMedia) GetTimestamp() time.Time {
	return evt.existing[0].Timestamp
}

func (evt *WALocalMedia) ConvertEdit(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message) (*bridgev2.ConvertedEdit, error) {
	meta := existing[0].Metadata.(*waid.MessageMetadata)
	if meta.Error != waid.MsgErrMediaNotFound || meta.FailedMediaMeta == nil {
		return nil, fmt.Errorf("%w: message doesn't miss media", bridgev2.ErrIgnoringRemoteEvent)
	}
	var media msgconv.PreparedMedia
	if err := json.Unmarshal(meta.FailedMediaMeta, &media); err != nil {
		return nil, fmt.Errorf("failed to unmarshal media metadata: %w", err)
	}
	if media.Info == nil {
		media.Info = &event.FileInfo{}
	}
	media.URL = evt.url
	media.File = nil
	media.Info.Size = evt.size
	if media.Info.MimeType == "" && media.FailedKeys != nil {
		media.Info.MimeType = media.FailedKeys.MimeType
	}
	media.FillFileName()
	// Event type can't be changed when editing, so stickers become images.
	if media.Type == event.EventSticker {
		media.MsgType = event.MsgImage
	}
	fixed := *meta
	fixed.Error = ""
	part := &bridgev2.ConvertedMessagePart{
		Type:       event.EventMessage,
		Content:    media.MessageEventContent,
		Extra:      media.Extra,
		DBMetadata: &fixed,
	}
	return &bridgev2.ConvertedEdit{
		ModifiedParts: []*bridgev2.ConvertedEditPart{part.ToEditPart(existing[0])},
	}, nil
}

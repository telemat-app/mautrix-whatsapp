package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types/events"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-whatsapp/pkg/msgconv"
)

// ringingCall is a call the bridge posted an "Incoming call" message for, until WhatsApp says how it ended.
type ringingCall struct {
	portal   networkid.PortalKey
	msgID    networkid.MessageID
	video    bool
	accepted bool
	started  time.Time
}

var (
	ringingCalls     = map[string]*ringingCall{}
	ringingCallsLock sync.Mutex
)

func (wa *WhatsAppClient) rememberRingingCall(callID string, portal networkid.PortalKey, msgID networkid.MessageID, video bool) {
	ringingCallsLock.Lock()
	defer ringingCallsLock.Unlock()
	for id, call := range ringingCalls {
		if time.Since(call.started) > time.Hour {
			delete(ringingCalls, id)
		}
	}
	ringingCalls[string(wa.UserLogin.ID)+"|"+callID] = &ringingCall{portal: portal, msgID: msgID, video: video, started: time.Now()}
}

func (wa *WhatsAppClient) handleWACallAccept(evt *events.CallAccept) {
	ringingCallsLock.Lock()
	defer ringingCallsLock.Unlock()
	if call := ringingCalls[string(wa.UserLogin.ID)+"|"+evt.CallID]; call != nil {
		call.accepted = true
	}
}

// handleWACallTerminate turns the "Incoming call" message into the call log notice ("Call ended", "Video call missed"...)
// that clients show as a call, like the calls WhatsApp adds to the chat once they're over. Answering on the phone
// ends the call for the bridge ("accepted_elsewhere"), so a call answered there is logged as soon as it's answered.
func (wa *WhatsAppClient) handleWACallTerminate(ctx context.Context, evt *events.CallTerminate) {
	key := string(wa.UserLogin.ID) + "|" + evt.CallID
	ringingCallsLock.Lock()
	call := ringingCalls[key]
	delete(ringingCalls, key)
	ringingCallsLock.Unlock()
	if call == nil {
		return
	}
	outcome, state := "missed", "missed"
	switch {
	case evt.Reason == "accepted_elsewhere" || call.accepted:
		outcome, state = "ended", "ended"
	case strings.Contains(evt.Reason, "reject"):
		outcome, state = "rejected", "declined"
	}
	kind := "Call"
	if call.video {
		kind = "Video call"
	}
	existing, err := wa.Main.Bridge.DB.Message.GetAllPartsByID(ctx, wa.UserLogin.ID, call.msgID)
	if err != nil || len(existing) == 0 {
		zerolog.Ctx(ctx).Debug().Err(err).Str("call_id", evt.CallID).Msg("No incoming call message to log the call in")
		return
	}
	wa.UserLogin.QueueRemoteEvent(&WACallEnded{
		existing: existing,
		text:     fmt.Sprintf("%s %s", kind, outcome),
		call:     msgconv.TelematCall(call.video, state),
	})
	if state != "missed" {
		go wa.markCallRead(context.WithoutCancel(ctx), existing[len(existing)-1])
	}
}

// markCallRead marks a call the user answered or declined on the phone as read: the server counted its "Incoming call"
// message as unread, which the edit into how it ended doesn't change. A chat with other unread messages is left as is.
func (wa *WhatsAppClient) markCallRead(ctx context.Context, msg *database.Message) {
	log := wa.UserLogin.Log.With().Str("action", "mark call read").Stringer("event_id", msg.MXID).Logger()
	intent, ok := wa.UserLogin.User.DoublePuppet(ctx).(*matrix.ASIntent)
	if !ok || msg.HasFakeMXID() {
		return
	}
	portal, err := wa.Main.Bridge.GetExistingPortalByKey(ctx, msg.Room)
	if err != nil || portal == nil || portal.MXID == "" {
		log.Err(err).Msg("No room to mark the call read in")
		return
	}
	filter, err := json.Marshal(&mautrix.Filter{
		Room: &mautrix.RoomFilter{
			Rooms:    []id.RoomID{portal.MXID},
			Timeline: &mautrix.FilterPart{Limit: 1},
		},
	})
	if err != nil {
		log.Err(err).Msg("Failed to make the filter for the unread count")
		return
	}
	resp, err := intent.Matrix().FullSyncRequest(ctx, mautrix.ReqSync{
		FilterID:    string(filter),
		SetPresence: event.PresenceOffline,
	})
	if err != nil {
		log.Err(err).Msg("Failed to get the unread count")
		return
	}
	room := resp.Rooms.Join[portal.MXID]
	if room == nil || room.UnreadNotifications == nil || room.UnreadNotifications.NotificationCount != 1 {
		log.Debug().Msg("Not marking the call read, it isn't the only unread message")
		return
	}
	if err = intent.MarkRead(ctx, portal.MXID, msg.MXID, time.Now()); err != nil {
		log.Err(err).Msg("Failed to mark the call read")
		return
	}
	log.Debug().Msg("Marked the call read")
}

// WACallEnded edits an "Incoming call" message into how the call ended, keeping its time.
type WACallEnded struct {
	existing []*database.Message
	text     string
	call     map[string]any
}

var (
	_ bridgev2.RemoteEdit                  = (*WACallEnded)(nil)
	_ bridgev2.RemoteEventWithBundledParts = (*WACallEnded)(nil)
	_ bridgev2.RemoteEventWithTimestamp    = (*WACallEnded)(nil)
)

func (evt *WACallEnded) GetType() bridgev2.RemoteEventType { return bridgev2.RemoteEventEdit }

func (evt *WACallEnded) GetPortalKey() networkid.PortalKey { return evt.existing[0].Room }

func (evt *WACallEnded) AddLogContext(c zerolog.Context) zerolog.Context {
	return c.Str("message_id", string(evt.existing[0].ID)).Str("wa_event_type", "call ended")
}

func (evt *WACallEnded) GetSender() bridgev2.EventSender {
	return bridgev2.EventSender{Sender: evt.existing[0].SenderID, ForceEditOrigSender: true}
}

func (evt *WACallEnded) GetTargetMessage() networkid.MessageID { return evt.existing[0].ID }

func (evt *WACallEnded) GetTargetDBMessage() []*database.Message { return evt.existing }

func (evt *WACallEnded) GetTimestamp() time.Time { return evt.existing[0].Timestamp }

func (evt *WACallEnded) ConvertEdit(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message) (*bridgev2.ConvertedEdit, error) {
	part := &bridgev2.ConvertedMessagePart{
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType: event.MsgNotice,
			Body:    evt.text,
		},
		Extra: map[string]any{msgconv.TelematCallField: evt.call},
	}
	return &bridgev2.ConvertedEdit{
		ModifiedParts: []*bridgev2.ConvertedEditPart{part.ToEditPart(existing[0])},
	}, nil
}

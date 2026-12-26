// astrachat-sg - the Signal helper of AstraChat on Android.
//
// It connects to Signal as a linked device through signalmeow (mautrix-signal) and talks to AstraChat over stdin and
// stdout with the subset of signal-cli's JSON-RPC that AstraChat's Signal connector uses, so the same connector works
// with signal-cli on Windows and with this helper on the phone. One JSON object per line:
//
//	requests  {"jsonrpc":"2.0","id":"1","method":"listAccounts"}
//	answers   {"jsonrpc":"2.0","id":"1","result":[{"number":"+48..."}]}  or  {"jsonrpc":"2.0","id":"1","error":{"code":-1,"message":"..."}}
//	incoming  {"jsonrpc":"2.0","method":"receive","params":{"account":"+48...","envelope":{...}}}
//
// Methods: listAccounts, startLink, finishLink, send, sendReaction, sendReceipt, listContacts, listGroups, unregister.
// Envelopes follow signal-cli's shape for what AstraChat reads: dataMessage, syncMessage.sentMessage, receiptMessage.
//
// Files (up to 100 MiB) differ from signal-cli's: an attachment of a message carries a "ref" (media.go) and is fetched
// only when asked for, nothing is written to the disk:
//
//	downloadAttachment {"ref":"...","offset":0,"stream":true}  -> {"data":"<base64>","size":<the whole>}
//	  in parts of 4 MiB; with "stream" a part is answered while the rest is still being fetched (stream.go).
//	  Errors: GONE, TOO_LARGE, DOWNLOAD_FAILED, NO_NETWORK, BAD_REQUEST.
//	uploadAttachment {"upload":"<32 hex>","size":...,"offset":...,"data":"<base64>"}  -> {}, and {"ref":"..."} for the
//	  last part, once Signal has the file. Then "send" with
//	  "attachments":[{"ref","contentType","filename","voiceNote","gif","width","height","poster"}], "message" may be empty.
//
// Usage: libastrachat_sg.so <data directory> [device name] [--dns a,b,c]
//
// The helper writes nothing to stderr beyond warnings without content and nothing to any log file: message content
// never leaves the pipe. Closing stdin ends it.
package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"

	"go.mau.fi/mautrix-signal/pkg/libsignalgo"
	"go.mau.fi/mautrix-signal/pkg/signalmeow"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/events"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/store"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/types"
	"go.mau.fi/mautrix-signal/pkg/signalmeow/web"
	"google.golang.org/protobuf/proto"
)

const (
	maxLine = downloadPart/3*4 + 2<<20 // a part of a file in base64, and what comes with it
	fileFor = 8 * time.Minute          // a large file on a slow network
)

type request struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type helper struct {
	dataDir    string
	deviceName string
	log        zerolog.Logger
	db         *dbutil.Database
	container  *store.Container

	out   *json.Encoder
	outMu sync.Mutex

	mu      sync.Mutex
	cli     *signalmeow.Client
	cancel  context.CancelFunc
	linking chan signalmeow.ProvisioningResponse
	linkEnd context.CancelFunc
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: astrachat-sg <data directory> [device name] [--dns a,b]")
		os.Exit(2)
	}
	h := &helper{dataDir: os.Args[1], deviceName: "AstraChat"}
	for i := 2; i < len(os.Args); i++ {
		switch {
		case os.Args[i] == "--dns" && i+1 < len(os.Args):
			useDNS(strings.Split(os.Args[i+1], ","))
			i++
		case strings.TrimSpace(os.Args[i]) != "":
			h.deviceName = os.Args[i]
		}
	}
	h.log = zerolog.New(os.Stderr).Level(zerolog.ErrorLevel).With().Timestamp().Logger()
	h.out = json.NewEncoder(os.Stdout)
	h.out.SetEscapeHTML(false)

	if err := h.open(); err != nil {
		fmt.Fprintln(os.Stderr, "astrachat-sg: the store did not open:", err)
		os.Exit(1)
	}

	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 64*1024), maxLine)
	for in.Scan() {
		var req request
		if json.Unmarshal(in.Bytes(), &req) != nil || req.Method == "" {
			continue
		}
		// finishLink waits minutes for the phone; every call runs on its own.
		go h.handle(req)
	}
	h.stop()
	_ = h.db.Close()
}

func (h *helper) open() error {
	dir := filepath.Join(h.dataDir, "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	uri := "file:" + filepath.ToSlash(filepath.Join(dir, "signal.db")) + "?_foreign_keys=on&_journal_mode=WAL&_busy_timeout=10000&_txlock=immediate"
	raw, err := dbutil.NewWithDialect(uri, "sqlite3")
	if err != nil {
		return err
	}
	h.db = raw
	h.container = store.NewStore(raw, dbutil.ZeroLogger(h.log))
	return h.container.Upgrade(context.Background())
}

func (h *helper) write(v any) {
	h.outMu.Lock()
	defer h.outMu.Unlock()
	_ = h.out.Encode(v)
}

func (h *helper) reply(id json.RawMessage, result any, err error) {
	if len(id) == 0 {
		return
	}
	if err != nil {
		var re *rpcError
		if !errors.As(err, &re) {
			re = &rpcError{Code: -1, Message: err.Error()}
		}
		h.write(map[string]any{"jsonrpc": "2.0", "id": id, "error": re})
		return
	}
	h.write(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

func (e *rpcError) Error() string { return e.Message }

func fail(format string, args ...any) error {
	return &rpcError{Code: -1, Message: fmt.Sprintf(format, args...)}
}

func (h *helper) handle(req request) {
	defer func() {
		if r := recover(); r != nil {
			h.reply(req.ID, nil, fail("internal error"))
		}
	}()
	var p params
	if len(req.Params) > 0 && string(req.Params) != "null" {
		if err := json.Unmarshal(req.Params, &p); err != nil {
			h.reply(req.ID, nil, fail("bad params"))
			return
		}
	}
	limit := 2 * time.Minute
	if req.Method == "downloadAttachment" || req.Method == "uploadAttachment" {
		limit = fileFor
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	var result any
	var err error
	switch req.Method {
	case "listAccounts":
		result, err = h.listAccounts(ctx)
	case "startLink":
		result, err = h.startLink()
	case "finishLink":
		result, err = h.finishLink()
	case "send":
		result, err = h.send(ctx, p)
	case "downloadAttachment":
		result, err = h.downloadAttachment(ctx, p)
	case "uploadAttachment":
		result, err = h.uploadAttachment(ctx, p)
	case "sendReaction":
		result, err = h.sendReaction(ctx, p)
	case "sendReceipt":
		result, err = h.sendReceipt(ctx, p)
	case "listContacts":
		result, err = h.listContacts(ctx)
	case "listGroups":
		result, err = h.listGroups(ctx)
	case "unregister":
		result, err = h.unregister(ctx)
	default:
		err = &rpcError{Code: -32601, Message: "method not found"}
	}
	h.reply(req.ID, result, err)
}

type params struct {
	Account         string          `json:"account"`
	Message         string          `json:"message"`
	Recipient       json.RawMessage `json:"recipient"`
	GroupID         string          `json:"groupId"`
	QuoteTimestamp  uint64          `json:"quoteTimestamp"`
	QuoteAuthor     string          `json:"quoteAuthor"`
	QuoteMessage    string          `json:"quoteMessage"`
	Emoji           string          `json:"emoji"`
	TargetAuthor    string          `json:"targetAuthor"`
	TargetTimestamp json.RawMessage `json:"targetTimestamp"`
	Remove          bool            `json:"remove"`
	Type            string          `json:"type"`
	Attachments     []outgoing      `json:"attachments"`
	Ref             string          `json:"ref"`
	Offset          int64           `json:"offset"`
	Stream          bool            `json:"stream"`
	Upload          string          `json:"upload"`
	Size            int64           `json:"size"`
	Data            string          `json:"data"`
}

// ---- account and linking ----

func (h *helper) client() *signalmeow.Client {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.cli
}

func accountName(d *store.DeviceData) string {
	if d.Number != "" {
		return d.Number
	}
	return d.ACI.String()
}

func (h *helper) listAccounts(ctx context.Context) (any, error) {
	devices, err := h.container.GetAllDevices(ctx)
	if err != nil {
		return nil, err
	}
	for _, d := range devices {
		if d.ACI == uuid.Nil || d.Password == "" {
			continue // keys cleared after the phone removed this device
		}
		if err := h.connect(d); err != nil {
			return nil, err
		}
		return []map[string]string{{"number": accountName(&d.DeviceData)}}, nil
	}
	return []map[string]string{}, nil
}

// connect starts receiving for the account, once.
func (h *helper) connect(d *store.Device) error {
	h.mu.Lock()
	if h.cli != nil {
		h.mu.Unlock()
		return nil
	}
	cli := signalmeow.NewClient(d, h.log, h.onEvent)
	cli.SyncContactsOnConnect = true
	ctx, cancel := context.WithCancel(context.Background())
	h.cli, h.cancel = cli, cancel
	h.mu.Unlock()

	status, err := cli.StartReceiveLoops(ctx)
	if err != nil {
		h.mu.Lock()
		h.cli, h.cancel = nil, nil
		h.mu.Unlock()
		cancel()
		return err
	}
	go func() {
		for s := range status {
			if s.Event == signalmeow.SignalConnectionEventLoggedOut {
				h.loggedOut()
				return
			}
		}
	}()
	if d.MasterKey != nil {
		cli.QueueStorageSync(ctx)
	}
	return nil
}

func (h *helper) stop() {
	h.mu.Lock()
	cli, cancel := h.cli, h.cancel
	h.cli, h.cancel = nil, nil
	if h.linkEnd != nil {
		h.linkEnd()
	}
	h.mu.Unlock()
	if cli != nil {
		_ = cli.StopReceiveLoops()
	}
	if cancel != nil {
		cancel()
	}
}

// loggedOut: the phone removed this device. Its keys go and the helper ends; AstraChat then shows the problem and a
// new start asks for a new code.
func (h *helper) loggedOut() {
	if cli := h.client(); cli != nil {
		_ = cli.ClearKeysAndDisconnect(context.Background())
		_ = h.container.DeleteDevice(context.Background(), &cli.Store.DeviceData)
	}
	_ = os.Remove(filepath.Join(h.dataDir, "data", "accounts.json"))
	_ = h.db.Close()
	os.Exit(0)
}

func (h *helper) startLink() (any, error) {
	h.mu.Lock()
	if h.linkEnd != nil {
		h.linkEnd() // a code asked for again: the old one is dropped
	}
	ctx, cancel := context.WithCancel(context.Background())
	ctx = h.log.WithContext(ctx)
	ch := signalmeow.PerformProvisioning(ctx, h.container, h.deviceName, false)
	h.linking, h.linkEnd = ch, cancel
	h.mu.Unlock()

	select {
	case resp, ok := <-ch:
		if !ok || resp.State != signalmeow.StateProvisioningURLReceived || resp.Err != nil {
			cancel()
			return nil, fail("no link code")
		}
		return map[string]string{"deviceLinkUri": resp.ProvisioningURL}, nil
	case <-time.After(90 * time.Second):
		cancel()
		return nil, fail("no link code")
	}
}

func (h *helper) finishLink() (any, error) {
	h.mu.Lock()
	ch, cancel := h.linking, h.linkEnd
	h.linking = nil
	h.mu.Unlock()
	if ch == nil {
		return nil, fail("no link started")
	}
	defer cancel()
	for resp := range ch {
		switch {
		case resp.Err != nil || resp.State == signalmeow.StateProvisioningError:
			return nil, fail("link failed")
		case resp.State == signalmeow.StateProvisioningProcessingResponse:
			if resp.AllowContinue != nil {
				resp.AllowContinue()
			}
		case resp.State == signalmeow.StateProvisioningDataReceived:
			data := resp.ProvisioningData
			if data == nil || data.ACI == uuid.Nil {
				return nil, fail("link failed")
			}
			device, err := h.container.DeviceByACI(context.Background(), data.ACI)
			if err != nil || device == nil {
				return nil, fail("link failed")
			}
			if err := h.connect(device); err != nil {
				return nil, err
			}
			h.markLinked(accountName(data))
			return map[string]string{"number": accountName(data), "aci": data.ACI.String()}, nil
		}
	}
	return nil, fail("link expired")
}

// markLinked writes what AstraChat checks to know an account was set up here (signal-cli keeps the same file).
func (h *helper) markLinked(number string) {
	body, _ := json.Marshal(map[string]any{"accounts": []map[string]string{{"number": number}}, "version": 2})
	_ = os.WriteFile(filepath.Join(h.dataDir, "data", "accounts.json"), body, 0o600)
}

func (h *helper) unregister(ctx context.Context) (any, error) {
	cli := h.client()
	if cli == nil {
		return nil, fail("not linked")
	}
	// Unlike signal-cli, a linked device can remove itself: the phone's list of linked devices drops it too.
	unlinkErr := cli.Unlink(ctx)
	_ = cli.ClearKeysAndDisconnect(ctx)
	_ = h.container.DeleteDevice(ctx, &cli.Store.DeviceData)
	h.stop()
	_ = os.Remove(filepath.Join(h.dataDir, "data", "accounts.json"))
	if unlinkErr != nil {
		return nil, fail("unlink failed")
	}
	return map[string]any{}, nil
}

// ---- sending ----

func (h *helper) ready() (*signalmeow.Client, error) {
	cli := h.client()
	if cli == nil {
		return nil, fail("not linked")
	}
	return cli, nil
}

// aci reads an ACI, or the owner when AstraChat names them by their number.
func aci(cli *signalmeow.Client, value string) (uuid.UUID, bool) {
	if id, err := uuid.Parse(value); err == nil && id != uuid.Nil {
		return id, true
	}
	if value != "" && (value == cli.Store.Number || strings.HasPrefix(value, "+")) {
		return cli.Store.ACI, true
	}
	return uuid.Nil, false
}

func firstRecipient(raw json.RawMessage) string {
	var list []string
	if json.Unmarshal(raw, &list) == nil && len(list) > 0 {
		return list[0]
	}
	var one string
	_ = json.Unmarshal(raw, &one)
	return one
}

func now() uint64 { return uint64(time.Now().UnixMilli()) }

// deliver sends a data message to a person or a group and answers as signal-cli does.
func (h *helper) deliver(ctx context.Context, cli *signalmeow.Client, p params, dm *signalpb.DataMessage) (any, error) {
	content := signalmeow.WrapDataMessage(dm)
	var results []map[string]string
	if p.GroupID != "" {
		gid := types.GroupIdentifier(p.GroupID)
		if _, err := gid.Bytes(); err != nil {
			return nil, fail("bad group")
		}
		res, err := cli.SendGroupMessage(ctx, gid, content)
		if err != nil {
			return nil, fail("send failed")
		}
		for range res.SuccessfullySentTo {
			results = append(results, map[string]string{"type": "SUCCESS"})
		}
		for range res.FailedToSendTo {
			results = append(results, map[string]string{"type": "NETWORK_FAILURE"})
		}
	} else {
		to, err := uuid.Parse(firstRecipient(p.Recipient))
		if err != nil || to == uuid.Nil {
			return nil, fail("bad recipient")
		}
		res := cli.SendMessage(ctx, libsignalgo.NewACIServiceID(to), content)
		kind := "SUCCESS"
		if !res.WasSuccessful {
			kind = "NETWORK_FAILURE"
		}
		results = append(results, map[string]string{"type": kind})
	}
	if results == nil {
		results = []map[string]string{}
	}
	return map[string]any{"timestamp": dm.GetTimestamp(), "results": results}, nil
}

func (h *helper) send(ctx context.Context, p params) (any, error) {
	cli, err := h.ready()
	if err != nil {
		return nil, err
	}
	if p.Message == "" && len(p.Attachments) == 0 {
		return nil, fail("empty message")
	}
	dm := &signalpb.DataMessage{Timestamp: proto.Uint64(now())}
	if p.Message != "" {
		dm.Body = proto.String(p.Message)
	}
	files, ok := pointers(p.Attachments, dm.GetTimestamp())
	if !ok {
		return nil, fail("BAD_REQUEST")
	}
	dm.Attachments = files
	if p.QuoteTimestamp > 0 {
		if author, ok := aci(cli, p.QuoteAuthor); ok {
			dm.Quote = &signalpb.DataMessage_Quote{
				Id:              proto.Uint64(p.QuoteTimestamp),
				AuthorAciBinary: author[:],
				Text:            proto.String(p.QuoteMessage),
				Type:            signalpb.DataMessage_Quote_NORMAL.Enum(),
			}
		}
	}
	return h.deliver(ctx, cli, p, dm)
}

// downloadAttachment: a part of a file of a message, from p.Offset (parts.go, stream.go).
func (h *helper) downloadAttachment(ctx context.Context, p params) (any, error) {
	if _, err := h.ready(); err != nil {
		return nil, err
	}
	a := pointerOf(p.Ref)
	if a == nil {
		return nil, fail("BAD_REQUEST")
	}
	if a.GetSize() > maxDownload {
		return nil, fail("TOO_LARGE")
	}
	if data := received.kept(p.Ref); data != nil {
		return part(p, data)
	}
	if p.Stream {
		answer, code := streaming.answer(ctx, p.Ref, int64(a.GetSize()), p.Offset, func(ctx context.Context, g *growing) string {
			path := "/attachments/" + a.GetCdnKey()
			if a.GetCdnId() != 0 {
				path = fmt.Sprintf("/attachments/%d", a.GetCdnId())
			}
			resp, err := web.GetAttachment(ctx, path, a.GetCdnNumber())
			if err != nil {
				return "NO_NETWORK"
			}
			defer resp.Body.Close()
			switch {
			case resp.StatusCode == http.StatusNotFound, resp.StatusCode == http.StatusForbidden && a.GetCdnNumber() <= 1:
				return "GONE"
			case resp.StatusCode != http.StatusOK:
				return "DOWNLOAD_FAILED"
			}
			return watchAttachment(g, a, resp.Body)
		})
		if code != "" {
			return nil, fail("%s", code)
		}
		return answer, nil
	}
	data, err := signalmeow.DownloadAttachmentWithPointer(ctx, a, nil, nil)
	switch {
	case errors.Is(err, signalmeow.ErrAttachmentNotFound):
		return nil, fail("GONE") // Signal keeps files for a while; the phone that got it still has it
	case err != nil:
		return nil, fail("DOWNLOAD_FAILED")
	case len(data) == 0 || len(data) > maxDownload:
		return nil, fail("TOO_LARGE")
	}
	return part(p, data)
}

func part(p params, data []byte) (any, error) {
	answer, ok := received.answer(p.Ref, data, p.Offset)
	if !ok {
		return nil, fail("BAD_REQUEST")
	}
	return answer, nil
}

// uploadAttachment takes a file to send in parts; with the last one the whole goes to Signal, encrypted.
func (h *helper) uploadAttachment(ctx context.Context, p params) (any, error) {
	cli, err := h.ready()
	if err != nil {
		return nil, err
	}
	data, err := base64.StdEncoding.DecodeString(p.Data)
	if err != nil || !sending.add(p.Upload, p.Size, p.Offset, data) {
		return nil, fail("BAD_REQUEST")
	}
	if p.Offset+int64(len(data)) < p.Size {
		return map[string]any{}, nil
	}
	whole := sending.take(p.Upload)
	if whole == nil {
		return nil, fail("BAD_REQUEST")
	}
	a, err := cli.UploadAttachment(ctx, whole)
	if err != nil {
		return nil, fail("UPLOAD_FAILED")
	}
	ref := refOf(a)
	if ref == "" {
		return nil, fail("UPLOAD_FAILED")
	}
	return map[string]any{"ref": ref}, nil
}

func (h *helper) sendReaction(ctx context.Context, p params) (any, error) {
	cli, err := h.ready()
	if err != nil {
		return nil, err
	}
	target, ok := aci(cli, p.TargetAuthor)
	var ts uint64
	if !ok || json.Unmarshal(p.TargetTimestamp, &ts) != nil || ts == 0 || p.Emoji == "" {
		return nil, fail("bad reaction")
	}
	dm := &signalpb.DataMessage{
		Timestamp: proto.Uint64(now()),
		Reaction: &signalpb.DataMessage_Reaction{
			Emoji:                 proto.String(p.Emoji),
			Remove:                proto.Bool(p.Remove),
			TargetAuthorAciBinary: target[:],
			TargetSentTimestamp:   proto.Uint64(ts),
		},
	}
	return h.deliver(ctx, cli, p, dm)
}

func (h *helper) sendReceipt(ctx context.Context, p params) (any, error) {
	cli, err := h.ready()
	if err != nil {
		return nil, err
	}
	to, err := uuid.Parse(firstRecipient(p.Recipient))
	var stamps []uint64
	if err != nil || to == uuid.Nil || json.Unmarshal(p.TargetTimestamp, &stamps) != nil || len(stamps) == 0 {
		return nil, fail("bad receipt")
	}
	res := cli.SendMessage(ctx, libsignalgo.NewACIServiceID(to), signalmeow.ReadReceptMessageForTimestamps(stamps))
	if !res.WasSuccessful {
		return nil, fail("send failed")
	}
	return map[string]any{}, nil
}

// ---- names ----

func recipientName(r *types.Recipient) string {
	for _, n := range []string{r.Nickname, r.ContactName, r.Profile.Name} {
		if strings.TrimSpace(n) != "" {
			return n
		}
	}
	return ""
}

func (h *helper) listContacts(ctx context.Context) (any, error) {
	cli, err := h.ready()
	if err != nil {
		return nil, err
	}
	contacts, err := cli.Store.RecipientStore.LoadAllContacts(ctx)
	if err != nil {
		return nil, fail("contacts unavailable")
	}
	list := make([]map[string]any, 0, len(contacts))
	for _, c := range contacts {
		if c == nil || c.ACI == uuid.Nil {
			continue
		}
		list = append(list, map[string]any{
			"uuid":     c.ACI.String(),
			"number":   c.E164,
			"name":     c.ContactName,
			"nickName": c.Nickname,
			"profile":  map[string]string{"givenName": c.Profile.Name, "familyName": ""},
		})
	}
	return list, nil
}

func (h *helper) listGroups(ctx context.Context) (any, error) {
	cli, err := h.ready()
	if err != nil {
		return nil, err
	}
	rows, err := h.db.Query(ctx, "SELECT group_identifier FROM signalmeow_groups WHERE account_id=$1", cli.Store.ACI)
	if err != nil {
		return nil, fail("groups unavailable")
	}
	var ids []types.GroupIdentifier
	for rows.Next() {
		var id string
		if rows.Scan(&id) == nil {
			ids = append(ids, types.GroupIdentifier(id))
		}
	}
	_ = rows.Close()
	list := make([]map[string]string, 0, len(ids))
	for _, id := range ids {
		group, _, err := cli.RetrieveGroupByID(ctx, id, 0)
		if err != nil || group == nil {
			continue // left, or no longer reachable
		}
		list = append(list, map[string]string{"id": string(id), "name": group.Title})
	}
	return list, nil
}

// senderName: the owner's name for a contact, from the store (kept in memory for the run).
func (h *helper) senderName(cli *signalmeow.Client, id uuid.UUID) (string, string) {
	r, err := cli.Store.RecipientStore.LoadAndUpdateRecipient(context.Background(), id, uuid.Nil, nil)
	if err != nil || r == nil {
		return "", ""
	}
	return recipientName(r), r.E164
}

// ---- receiving ----

func (h *helper) onEvent(evt events.SignalEvent) bool {
	cli := h.client()
	if cli == nil {
		return true
	}
	var envelope map[string]any
	switch e := evt.(type) {
	case *events.ChatEvent:
		if dm, ok := e.Event.(*signalpb.DataMessage); ok {
			envelope = h.dataEnvelope(cli, e.Info, dm)
		}
	case *events.Receipt:
		envelope = receiptEnvelope(e)
	case *events.LoggedOut:
		go h.loggedOut()
	}
	if envelope != nil {
		h.write(map[string]any{
			"jsonrpc": "2.0",
			"method":  "receive",
			"params":  map[string]any{"account": accountName(&cli.Store.DeviceData), "envelope": envelope},
		})
	}
	return true
}

// chatOf tells a group (its id, base64) from a person (an ACI) in signalmeow's chat id.
func chatOf(chatID string) (group string, person uuid.UUID) {
	if id, err := uuid.Parse(chatID); err == nil {
		return "", id
	}
	if _, err := types.GroupIdentifier(chatID).Bytes(); err == nil {
		return chatID, uuid.Nil
	}
	return "", uuid.Nil
}

func (h *helper) dataEnvelope(cli *signalmeow.Client, info events.MessageInfo, dm *signalpb.DataMessage) map[string]any {
	group, person := chatOf(info.ChatID)
	data := map[string]any{"timestamp": dm.GetTimestamp()}
	if dm.Body != nil {
		data["message"] = dm.GetBody()
	}
	if len(dm.Attachments) > 0 {
		list := make([]map[string]any, 0, len(dm.Attachments))
		for _, a := range dm.Attachments {
			list = append(list, attachmentJSON(a))
		}
		data["attachments"] = list
		if dm.GetIsViewOnce() {
			data["viewOnce"] = true
		}
	}
	if dm.Sticker != nil {
		data["sticker"] = map[string]any{"stickerId": dm.Sticker.GetStickerId()}
	}
	if group != "" {
		data["groupInfo"] = map[string]string{"groupId": group}
	}
	if q := dm.Quote; q != nil {
		quote := map[string]any{"id": q.GetId()}
		if a, err := signalmeow.ParseStringOrBinaryUUID(q.GetAuthorAci(), q.GetAuthorAciBinary()); err == nil && a != uuid.Nil {
			quote["authorUuid"] = a.String()
		}
		data["quote"] = quote
	}
	if r := dm.Reaction; r != nil {
		reaction := map[string]any{"emoji": r.GetEmoji(), "targetSentTimestamp": r.GetTargetSentTimestamp(), "isRemove": r.GetRemove()}
		if a, err := signalmeow.ParseStringOrBinaryUUID(r.GetTargetAuthorAci(), r.GetTargetAuthorAciBinary()); err == nil && a != uuid.Nil {
			reaction["targetAuthorUuid"] = a.String()
		}
		data["reaction"] = reaction
	}
	if _, ok := data["message"]; !ok && data["attachments"] == nil && data["sticker"] == nil && data["reaction"] == nil {
		return nil // group changes, calls, expiry timers, profile keys: nothing AstraChat shows
	}

	if info.Sender == cli.Store.ACI {
		// Written by the owner on another device (the phone's Signal).
		if group == "" {
			if person == uuid.Nil {
				return nil
			}
			data["destinationUuid"] = person.String()
		}
		return map[string]any{
			"sourceUuid":  cli.Store.ACI.String(),
			"timestamp":   dm.GetTimestamp(),
			"syncMessage": map[string]any{"sentMessage": data},
		}
	}
	name, number := h.senderName(cli, info.Sender)
	envelope := map[string]any{"sourceUuid": info.Sender.String(), "timestamp": dm.GetTimestamp(), "dataMessage": data}
	if name != "" {
		envelope["sourceName"] = name
	}
	if number != "" {
		envelope["sourceNumber"] = number
	}
	return envelope
}

func receiptEnvelope(e *events.Receipt) map[string]any {
	if e.Content == nil || e.Sender == uuid.Nil {
		return nil
	}
	t := e.Content.GetType()
	return map[string]any{
		"sourceUuid": e.Sender.String(),
		"receiptMessage": map[string]any{
			"isDelivery": t == signalpb.ReceiptMessage_DELIVERY,
			"isRead":     t == signalpb.ReceiptMessage_READ,
			"isViewed":   t == signalpb.ReceiptMessage_VIEWED,
			"timestamps": e.Content.GetTimestamp(),
		},
	}
}

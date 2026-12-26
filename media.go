package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"strings"
	"unicode/utf8"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"
)

// Files of messages. AstraChat gets a "ref" for each: what fetching the file takes (its place on Signal's server, its
// key, digest and size), base64url. A ref opens that one file only. Nothing here touches the disk.

const (
	maxRef    = 1500
	maxPoster = 64 << 10 // AttachmentRules.MaxInlinePosterBytes
	maxFiles  = 10       // AttachmentRules.MaxFiles
)

// attachmentJSON: an attachment of a message in signal-cli's shape, plus "ref" and "posterData" (a film's or photo's
// small JPEG that came with the message). No "ref" when there is nothing to fetch it with.
func attachmentJSON(a *signalpb.AttachmentPointer) map[string]any {
	out := map[string]any{"contentType": a.GetContentType()}
	if name := a.GetFileName(); name != "" {
		out["filename"] = name
	}
	if a.GetSize() > 0 {
		out["size"] = a.GetSize()
	}
	if a.GetWidth() > 0 && a.GetHeight() > 0 {
		out["width"], out["height"] = a.GetWidth(), a.GetHeight()
	}
	if a.GetFlags()&uint32(signalpb.AttachmentPointer_VOICE_MESSAGE) != 0 {
		out["isVoiceNote"] = true
	}
	if a.GetFlags()&uint32(signalpb.AttachmentPointer_GIF) != 0 {
		out["isGif"] = true
	}
	if ref := refOf(a); ref != "" {
		out["ref"] = ref
	}
	if t := a.GetThumbnail(); isJPEG(t) {
		out["posterData"] = base64.StdEncoding.EncodeToString(t)
	}
	return out
}

func isJPEG(b []byte) bool {
	return len(b) > 3 && len(b) <= maxPoster && b[0] == 0xFF && b[1] == 0xD8
}

func refOf(a *signalpb.AttachmentPointer) string {
	short := &signalpb.AttachmentPointer{
		AttachmentIdentifier: a.AttachmentIdentifier,
		Key:                  a.Key,
		Digest:               a.Digest,
		Size:                 a.Size,
		CdnNumber:            a.CdnNumber,
	}
	if !fetchable(short) {
		return ""
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(short)
	if err != nil {
		return ""
	}
	ref := base64.RawURLEncoding.EncodeToString(raw)
	if len(ref) > maxRef {
		return ""
	}
	return ref
}

func fetchable(a *signalpb.AttachmentPointer) bool {
	return (a.GetCdnId() != 0 || validCDNKey(a.GetCdnKey())) && len(a.Key) == 64 && len(a.Digest) == sha256.Size && a.GetSize() > 0
}

// validCDNKey: the key becomes a part of the address of the file, so nothing that could lead elsewhere is taken.
func validCDNKey(key string) bool {
	if key == "" || len(key) > 256 {
		return false
	}
	for _, c := range key {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// pointerOf reads a ref back, or nil.
func pointerOf(ref string) *signalpb.AttachmentPointer {
	if ref == "" || len(ref) > maxRef {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(ref)
	if err != nil {
		return nil
	}
	a := &signalpb.AttachmentPointer{}
	if proto.Unmarshal(raw, a) != nil || !fetchable(a) {
		return nil
	}
	return a
}

// watchAttachment decrypts an attachment into g while AstraChat reads it. "" when it is whole and sound.
func watchAttachment(g *growing, a *signalpb.AttachmentPointer, body io.Reader) string {
	o, err := newOpener(g, a.Key[:32], a.Key[32:], nil, sha256.Size)
	if err != nil {
		return "DOWNLOAD_FAILED"
	}
	digest := sha256.New()
	limit := max(int64(a.GetSize()), 32<<10) * 2 // files are padded to hide their size, never this much
	if _, err := io.Copy(io.MultiWriter(o, digest), io.LimitReader(body, limit)); err != nil {
		return "DOWNLOAD_FAILED"
	}
	if o.check(false) != nil || !hmac.Equal(digest.Sum(nil), a.Digest) {
		return "DOWNLOAD_FAILED"
	}
	return ""
}

// outgoing is one file of a "send": uploaded before ("ref" from uploadAttachment), described here.
type outgoing struct {
	Ref         string `json:"ref"`
	ContentType string `json:"contentType"`
	Filename    string `json:"filename"`
	VoiceNote   bool   `json:"voiceNote"`
	Gif         bool   `json:"gif"`
	Width       uint32 `json:"width"`
	Height      uint32 `json:"height"`
	Poster      string `json:"poster"` // base64 JPEG, a film's first picture
}

// pointers: the attachments of a message to send; false when one of them is not right.
func pointers(files []outgoing, now uint64) ([]*signalpb.AttachmentPointer, bool) {
	if len(files) > maxFiles {
		return nil, false
	}
	list := make([]*signalpb.AttachmentPointer, 0, len(files))
	for _, f := range files {
		a := pointerOf(f.Ref)
		if a == nil || !validType(f.ContentType) || len(f.Filename) > 255 || !utf8.ValidString(f.Filename) {
			return nil, false
		}
		a.ContentType = proto.String(f.ContentType)
		a.UploadTimestamp = proto.Uint64(now)
		if f.Filename != "" && !f.VoiceNote {
			a.FileName = proto.String(f.Filename)
		}
		if f.VoiceNote {
			a.Flags = proto.Uint32(uint32(signalpb.AttachmentPointer_VOICE_MESSAGE))
		} else if f.Gif {
			a.Flags = proto.Uint32(uint32(signalpb.AttachmentPointer_GIF))
		}
		if f.Width > 0 && f.Height > 0 && f.Width <= 1<<16 && f.Height <= 1<<16 {
			a.Width, a.Height = proto.Uint32(f.Width), proto.Uint32(f.Height)
		}
		if f.Poster != "" && len(f.Poster) <= maxPoster/3*4+4 {
			if poster, err := base64.StdEncoding.DecodeString(f.Poster); err == nil && isJPEG(poster) {
				a.Thumbnail = poster
			}
		}
		list = append(list, a)
	}
	return list, true
}

func validType(mime string) bool {
	kind, sub, ok := strings.Cut(mime, "/")
	if !ok || kind == "" || sub == "" || len(mime) > 100 {
		return false
	}
	for _, c := range kind + sub {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || strings.ContainsRune("-+._", c)) {
			return false
		}
	}
	return true
}

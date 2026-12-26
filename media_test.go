package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"testing"

	"go.mau.fi/mautrix-signal/pkg/signalmeow/protobuf/signalpb"
	"google.golang.org/protobuf/proto"
)

// These run without libsignal: go test media.go media_test.go stream.go stream_test.go parts.go parts_test.go

// sealed: a file as Signal keeps it (zeros after it hide its size, then AES-CBC and HMAC) and its pointer.
func sealed(size, padded int) (plain, body []byte, a *signalpb.AttachmentPointer) {
	plain = make([]byte, size)
	key, iv := make([]byte, 64), make([]byte, 16)
	_, _ = rand.Read(plain)
	_, _ = rand.Read(key)
	_, _ = rand.Read(iv)
	full := append(append([]byte(nil), plain...), make([]byte, padded-size)...)
	pad := aes.BlockSize - padded%aes.BlockSize
	full = append(full, bytes.Repeat([]byte{byte(pad)}, pad)...)
	block, _ := aes.NewCipher(key[:32])
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(full, full)
	body = append(iv, full...)
	mac := hmac.New(sha256.New, key[32:])
	mac.Write(body)
	body = mac.Sum(body)
	digest := sha256.Sum256(body)
	return plain, body, &signalpb.AttachmentPointer{
		AttachmentIdentifier: &signalpb.AttachmentPointer_CdnKey{CdnKey: "aB3-_x"}, CdnNumber: proto.Uint32(3),
		Key: key, Digest: digest[:], Size: proto.Uint32(uint32(size)), ContentType: proto.String("video/mp4"),
	}
}

func TestAnAttachmentIsReadOnTheWay(t *testing.T) {
	plain, body, a := sealed(600_003, 640_000)
	g := newGrowing(int64(len(plain)))
	if code := watchAttachment(g, pointerOf(refOf(a)), bytes.NewReader(body)); code != "" {
		t.Fatal(code)
	}
	if !bytes.Equal(g.data, plain) {
		t.Fatal("different file")
	}
	body[len(body)/2] ^= 1
	if code := watchAttachment(newGrowing(int64(len(plain))), a, bytes.NewReader(body)); code != "DOWNLOAD_FAILED" {
		t.Fatal("a changed file was taken", code)
	}
}

func TestAttachmentsCarryWhatAstraChatShows(t *testing.T) {
	_, _, a := sealed(100, 541)
	a.FileName, a.Width, a.Height = proto.String("wakacje.mp4"), proto.Uint32(640), proto.Uint32(480)
	a.Flags = proto.Uint32(8)
	a.Thumbnail = []byte{0xFF, 0xD8, 0xFF, 0xE0}
	out := attachmentJSON(a)
	if out["filename"] != "wakacje.mp4" || out["size"] != uint32(100) || out["width"] != uint32(640) || out["isGif"] != true ||
		out["posterData"] == nil || out["ref"] == nil || out["isVoiceNote"] != nil {
		t.Fatal(out)
	}
	if _, ok := attachmentJSON(&signalpb.AttachmentPointer{ContentType: proto.String("image/png")})["ref"]; ok {
		t.Fatal("a ref without anything to fetch")
	}
}

func TestARefThatLeadsElsewhereIsRefused(t *testing.T) {
	for _, key := range []string{"../x", "a/b", "a?b", "", "a%2f"} {
		_, _, a := sealed(10, 541)
		a.AttachmentIdentifier = &signalpb.AttachmentPointer_CdnKey{CdnKey: key}
		raw, _ := proto.Marshal(a)
		if refOf(a) != "" || pointerOf(base64.RawURLEncoding.EncodeToString(raw)) != nil {
			t.Fatal("taken:", key)
		}
	}
	if pointerOf("!!!") != nil || pointerOf("") != nil {
		t.Fatal("not a ref")
	}
}

func TestFilesToSend(t *testing.T) {
	_, _, a := sealed(10, 541)
	poster := base64.StdEncoding.EncodeToString([]byte{0xFF, 0xD8, 0xFF, 0xE0})
	list, ok := pointers([]outgoing{
		{Ref: refOf(a), ContentType: "video/mp4", Filename: "film.mp4", Width: 10, Height: 20, Poster: poster},
		{Ref: refOf(a), ContentType: "audio/mp4", Filename: "nagranie.m4a", VoiceNote: true},
		{Ref: refOf(a), ContentType: "video/mp4", Gif: true},
	}, 5)
	if !ok || len(list) != 3 || list[0].GetFileName() != "film.mp4" || len(list[0].GetThumbnail()) != 4 || list[0].GetWidth() != 10 ||
		list[1].GetFlags() != 1 || list[1].FileName != nil || list[2].GetFlags() != 8 || list[0].GetUploadTimestamp() != 5 {
		t.Fatal(list, ok)
	}
	for _, bad := range [][]outgoing{
		{{Ref: "x", ContentType: "image/png"}},
		{{Ref: refOf(a), ContentType: "image"}},
		{{Ref: refOf(a), ContentType: "image/p\nng"}},
		make([]outgoing, 11),
	} {
		if _, ok := pointers(bad, 5); ok {
			t.Fatal("taken", bad)
		}
	}
}

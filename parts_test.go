package main

import (
	"bytes"
	"encoding/base64"
	"testing"
	"time"
)

func TestALargeFileGoesInPartsAndIsForgottenWithTheLast(t *testing.T) {
	p := &parts{files: map[string]keptFile{}, now: time.Now}
	data := bytes.Repeat([]byte{7}, downloadPart*2+10)
	var got []byte
	for offset := int64(0); offset < int64(len(data)); {
		answer, ok := p.answer("r", data, offset)
		if !ok || answer["size"] != int64(len(data)) {
			t.Fatalf("offset %d: %v", offset, ok)
		}
		part, _ := base64.StdEncoding.DecodeString(answer["data"].(string))
		if len(part) == 0 || len(part) > downloadPart {
			t.Fatalf("part of %d bytes", len(part))
		}
		got = append(got, part...)
		offset += int64(len(part))
		if offset < int64(len(data)) && p.kept("r") == nil {
			t.Fatal("not kept for the next part")
		}
	}
	if !bytes.Equal(got, data) {
		t.Fatal("parts do not make the file")
	}
	if p.kept("r") != nil {
		t.Fatal("still kept after the last part")
	}
}

func TestASmallFileIsOnePartAndNotKept(t *testing.T) {
	p := &parts{files: map[string]keptFile{}, now: time.Now}
	answer, ok := p.answer("r", []byte("abc"), 0)
	if !ok || answer["size"] != int64(3) || answer["data"] != "YWJj" || p.kept("r") != nil {
		t.Fatalf("unexpected %v %v", answer, ok)
	}
	if _, ok := p.answer("r", []byte("abc"), 3); ok {
		t.Fatal("offset past the end accepted")
	}
}

func TestKeptFilesExpireAndOnlyAFewAreKept(t *testing.T) {
	now := time.Unix(1000, 0)
	p := &parts{files: map[string]keptFile{}, now: func() time.Time { return now }}
	big := make([]byte, downloadPart+1)
	for i, ref := range []string{"a", "b", "c"} {
		now = now.Add(time.Duration(i) * time.Second)
		p.answer(ref, big, 0)
	}
	if p.kept("a") != nil || p.kept("b") == nil || p.kept("c") == nil {
		t.Fatal("the oldest should make room")
	}
	now = now.Add(keptFor + time.Second)
	if p.kept("c") != nil {
		t.Fatal("kept past its time")
	}
}

const name = "0123456789abcdef0123456789abcdef"

func TestAFileToSendComesInPartsAndIsTakenOnce(t *testing.T) {
	u := &uploads{files: map[string]*upload{}, now: time.Now}
	data := bytes.Repeat([]byte{9}, downloadPart*2+5)
	for offset := 0; offset < len(data); offset += downloadPart {
		end := min(offset+downloadPart, len(data))
		if !u.add(name, int64(len(data)), int64(offset), data[offset:end]) {
			t.Fatalf("part at %d refused", offset)
		}
	}
	if got := u.take(name); !bytes.Equal(got, data) {
		t.Fatal("parts do not make the file")
	}
	if u.take(name) != nil {
		t.Fatal("taken twice")
	}
	u.add(name, 10, 0, []byte("abc"))
	if u.take(name) != nil {
		t.Fatal("taken before it was whole")
	}
}

func TestPartsOutOfOrderOrTooLargeAreRefused(t *testing.T) {
	u := &uploads{files: map[string]*upload{}, now: time.Now}
	if u.add("not-a-name", 10, 0, []byte("abc")) || u.add(name, maxMedia+1, 0, []byte("abc")) {
		t.Fatal("bad name or size accepted")
	}
	if u.add(name, 10, 3, []byte("abc")) {
		t.Fatal("a part without the ones before accepted")
	}
	if !u.add(name, 4, 0, []byte("abc")) || u.add(name, 4, 3, []byte("de")) {
		t.Fatal("a part past the said size accepted")
	}
	if u.take(name) != nil {
		t.Fatal("a refused file kept")
	}
}

func TestMediaDataTakesDataOrAnUpload(t *testing.T) {
	sending = &uploads{files: map[string]*upload{}, now: time.Now}
	if got := mediaData("YWJj", ""); string(got) != "abc" {
		t.Fatalf("data: %q", got)
	}
	sending.add(name, 3, 0, []byte("xyz"))
	if got := mediaData("", name); string(got) != "xyz" {
		t.Fatalf("upload: %q", got)
	}
	if mediaData("", name) != nil || mediaData("", "") != nil || mediaData("!!", "") != nil {
		t.Fatal("nothing to send gave a file")
	}
}

func TestUploadsExpire(t *testing.T) {
	now := time.Unix(1000, 0)
	u := &uploads{files: map[string]*upload{}, now: func() time.Time { return now }}
	u.add(name, 3, 0, []byte("abc"))
	now = now.Add(uploadFor + time.Second)
	if u.take(name) != nil {
		t.Fatal("kept past its time")
	}
}

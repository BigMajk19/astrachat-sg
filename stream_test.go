package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"testing"
	"time"
)

func streamPart(t *testing.T, s *streams, size, offset int64, fetch func(context.Context, *growing) string) ([]byte, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	answer, code := s.answer(ctx, "r", size, offset, fetch)
	if code != "" {
		return nil, code
	}
	if answer["size"] != size {
		t.Fatalf("size %v", answer["size"])
	}
	part, _ := base64.StdEncoding.DecodeString(answer["data"].(string))
	return part, ""
}

func TestAFilmIsHandedOverWhileItComesInAndItsEndOnlyOnceChecked(t *testing.T) {
	s := &streams{files: map[string]*growing{}}
	film := make([]byte, 3*streamStep)
	_, _ = rand.Read(film)
	more, checked := make(chan struct{}), make(chan struct{})
	fetch := func(_ context.Context, g *growing) string {
		_, _ = g.Write(film[:streamStep])
		<-more
		_, _ = g.Write(film[streamStep:])
		<-checked
		return ""
	}
	size := int64(len(film))
	first, code := streamPart(t, s, size, 0, fetch)
	if code != "" || !bytes.Equal(first, film[:streamStep]) {
		t.Fatalf("the start should come before the rest: %q, %d bytes", code, len(first))
	}
	close(more)
	second, code := streamPart(t, s, size, int64(len(first)), nil)
	if code != "" {
		t.Fatal(code)
	}
	got := append(first, second...)
	for len(got) < len(film)-1 {
		next, code := streamPart(t, s, size, int64(len(got)), nil)
		if code != "" {
			t.Fatal(code)
		}
		got = append(got, next...)
	}
	if len(got) != len(film)-1 {
		t.Fatal("the last byte came before the file was checked")
	}
	close(checked)
	last, code := streamPart(t, s, size, int64(len(got)), nil)
	if code != "" || !bytes.Equal(append(got, last...), film) {
		t.Fatal("the parts do not make the film")
	}
	if len(s.files) != 0 {
		t.Fatal("still kept after the last part")
	}
}

func TestAFilmThatFailsItsCheckEndsWithAnError(t *testing.T) {
	s := &streams{files: map[string]*growing{}}
	film := make([]byte, 2*streamStep)
	fail := make(chan struct{})
	fetch := func(_ context.Context, g *growing) string {
		_, _ = g.Write(film)
		<-fail
		return "GONE"
	}
	size := int64(len(film))
	first, code := streamPart(t, s, size, 0, fetch)
	if code != "" || int64(len(first)) != size-1 {
		t.Fatalf("%q %d", code, len(first))
	}
	close(fail)
	if _, code := streamPart(t, s, size, size-1, nil); code != "GONE" {
		t.Fatalf("got %q", code)
	}
	if _, code := streamPart(t, s, size, 5, nil); code != "NOT_STARTED" {
		t.Fatalf("a part of a forgotten film: %q", code)
	}
}

func TestAFilmOfAnotherSizeThanSaidOrTooLargeIsRefused(t *testing.T) {
	s := &streams{files: map[string]*growing{}}
	for _, real := range []int{5, 20} {
		_, code := streamPart(t, s, 10, 0, func(_ context.Context, g *growing) string {
			if _, err := g.Write(make([]byte, real)); err != nil {
				return "DOWNLOAD_FAILED"
			}
			return ""
		})
		if code != "DOWNLOAD_FAILED" {
			t.Fatalf("%d bytes instead of 10: %q", real, code)
		}
	}
	if _, code := streamPart(t, s, maxDownload+1, 0, nil); code != "TOO_LARGE" {
		t.Fatal(code)
	}
	if _, code := streamPart(t, s, 0, 0, nil); code != "BAD_REQUEST" {
		t.Fatal(code)
	}
}

func TestOnlyAFewFilmsAreFetchedAtOnce(t *testing.T) {
	s := &streams{files: map[string]*growing{}}
	stopped := make(chan struct{})
	ctx := context.Background()
	fetch := func(ctx context.Context, g *growing) string {
		_, _ = g.Write(make([]byte, streamStep+1))
		<-ctx.Done()
		if g.size == 3*streamStep {
			close(stopped)
		}
		return "DOWNLOAD_FAILED"
	}
	s.answer(ctx, "a", 3*streamStep, 0, fetch)
	s.answer(ctx, "b", 4*streamStep, 0, fetch)
	s.answer(ctx, "c", 5*streamStep, 0, fetch)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the oldest fetch goes on")
	}
	if len(s.files) != 2 || s.files["a"] != nil {
		t.Fatal("the oldest should make room")
	}
}

// seal encrypts as WhatsApp (iv given, 10 bytes of MAC) and Signal (iv in front, whole MAC) do.
func seal(plain, key, macKey, iv []byte, macLen int, ivInFront bool) []byte {
	pad := aes.BlockSize - len(plain)%aes.BlockSize
	padded := append(append([]byte(nil), plain...), bytes.Repeat([]byte{byte(pad)}, pad)...)
	block, _ := aes.NewCipher(key)
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(padded, padded)
	m := hmac.New(sha256.New, macKey)
	m.Write(iv)
	m.Write(padded)
	out := append(padded, m.Sum(nil)[:macLen]...)
	if ivInFront {
		out = append(append([]byte(nil), iv...), out...)
	}
	return out
}

func TestAnEncryptedFilmOpensAsItComesInInAnyPieces(t *testing.T) {
	key, macKey, iv := make([]byte, 32), make([]byte, 32), make([]byte, 16)
	_, _ = rand.Read(key)
	_, _ = rand.Read(macKey)
	_, _ = rand.Read(iv)
	for _, length := range []int{1, 15, 16, 17, 1000, 4096} {
		plain := make([]byte, length)
		_, _ = rand.Read(plain)
		for _, signal := range []bool{false, true} {
			macLen, known := 10, iv
			padded := plain
			if signal {
				macLen, known = 32, nil
				padded = append(append([]byte(nil), plain...), make([]byte, 50)...) // hides the size
			}
			sealed := seal(padded, key, macKey, iv, macLen, signal)
			for _, piece := range []int{1, 7, 16, 333, len(sealed)} {
				g := newGrowing(int64(length))
				o, err := newOpener(g, key, macKey, known, macLen)
				if err != nil {
					t.Fatal(err)
				}
				_, _ = o.Write(sealed[:len(sealed)/2]) // a broken connection, then all over
				o.restart()
				for at := 0; at < len(sealed); at += piece {
					if _, err := o.Write(sealed[at:min(at+piece, len(sealed))]); err != nil {
						t.Fatal(err)
					}
				}
				if err := o.check(!signal); err != nil {
					t.Fatalf("%d bytes in pieces of %d: %v", length, piece, err)
				}
				if !bytes.Equal(g.data, plain) {
					t.Fatal("not the film")
				}
			}

			changed := append([]byte(nil), sealed...)
			changed[len(changed)-macLen-1] ^= 1
			g := newGrowing(int64(length))
			o, _ := newOpener(g, key, macKey, known, macLen)
			_, _ = o.Write(changed)
			if o.check(!signal) == nil {
				t.Fatal("a changed file passed")
			}
			g = newGrowing(int64(length))
			o, _ = newOpener(g, key, macKey, known, macLen)
			_, _ = o.Write(sealed[:len(sealed)-1])
			if o.check(!signal) == nil {
				t.Fatal("a cut-off file passed")
			}
		}
	}
}

package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"hash"
	"sync"
	"time"
)

// A film can be watched while it is still being fetched: a "download" with "stream" starts fetching in the background
// and each part is answered as soon as its bytes are here. The last byte is held back until the whole file is checked
// (its hash and signature), so AstraChat keeps only a file that is sound; when the check fails, the last part answers
// with an error and AstraChat drops what it has. The file is the same as in helpers/*/stream.go.
const (
	streamStep  = 256 << 10 // an answer waits for this much (or the rest), so parts are not tiny
	streamFor   = 8 * time.Minute
	streamIdle  = 90 * time.Second // nobody asks any more (the film was closed): fetching stops
	streamFiles = 2
)

var errStreamStopped = errors.New("stream stopped")

// growing is one file on its way. size is what the sender said and never changes; a file that turns out different fails.
type growing struct {
	mu      sync.Mutex
	changed chan struct{} // closed and replaced whenever something below changes
	data    []byte        // the file from its start; grows, never past size
	size    int64
	done    bool   // whole and checked
	failed  string // the error to answer with
	cancel  context.CancelFunc
	idle    *time.Timer
	asked   time.Time
}

func newGrowing(size int64) *growing {
	return &growing{changed: make(chan struct{}), size: size, asked: time.Now()}
}

func (g *growing) tell() {
	close(g.changed)
	g.changed = make(chan struct{})
}

// writeAt takes bytes of the file from offset on. A fetch that starts again brings the same bytes again.
func (g *growing) writeAt(b []byte, offset int64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.done || g.failed != "" {
		return errStreamStopped
	}
	end := offset + int64(len(b))
	if offset < 0 || offset > int64(len(g.data)) || end > g.size {
		return errors.New("the file is larger than said")
	}
	if g.data == nil {
		g.data = make([]byte, 0, g.size)
	}
	if end > int64(len(g.data)) {
		g.data = g.data[:end]
		copy(g.data[offset:], b)
		g.tell()
	} else {
		copy(g.data[offset:], b)
	}
	return nil
}

// Write appends, for a source that is a plain stream of the file.
func (g *growing) Write(b []byte) (int, error) {
	g.mu.Lock()
	at := int64(len(g.data))
	g.mu.Unlock()
	if err := g.writeAt(b, at); err != nil {
		return 0, err
	}
	return len(b), nil
}

// sum: the SHA-256 of what is here.
func (g *growing) sum() [32]byte {
	g.mu.Lock()
	defer g.mu.Unlock()
	return sha256.Sum256(g.data)
}

// finish ends the fetch: code "" means the file is whole and sound.
func (g *growing) finish(code string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.done || g.failed != "" {
		return
	}
	if code == "" && int64(len(g.data)) != g.size {
		code = "DOWNLOAD_FAILED"
	}
	if code == "" {
		g.done = true
	} else {
		g.failed, g.data = code, nil
	}
	g.tell()
}

// part waits for the bytes from offset and returns some of them, or an error code.
func (g *growing) part(ctx context.Context, offset int64) ([]byte, string) {
	for {
		g.mu.Lock()
		g.asked = time.Now()
		if g.failed != "" {
			g.mu.Unlock()
			return nil, g.failed
		}
		if offset < 0 || offset >= g.size {
			g.mu.Unlock()
			return nil, "BAD_REQUEST"
		}
		ready := int64(len(g.data))
		if !g.done {
			ready = min(ready, g.size-1)
		}
		if ready-offset >= streamStep || ready > offset && ready >= g.size-1 {
			out := append([]byte(nil), g.data[offset:min(offset+downloadPart, ready)]...)
			g.mu.Unlock()
			return out, ""
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, "NO_NETWORK"
		}
	}
}

// streams are the files being fetched this way, by ref.
type streams struct {
	mu    sync.Mutex
	files map[string]*growing
}

var streaming = &streams{files: map[string]*growing{}}

// answer gives the part from offset of the file under ref. A first part starts fetch in the background unless the
// file is on its way already; fetch writes into the growing file and returns "" once it checked the whole, or an
// error code. The answer has the shape of parts.answer.
func (s *streams) answer(ctx context.Context, ref string, size, offset int64, fetch func(context.Context, *growing) string) (map[string]any, string) {
	if size <= 0 {
		return nil, "BAD_REQUEST"
	}
	if size > maxDownload {
		return nil, "TOO_LARGE"
	}
	s.mu.Lock()
	g := s.files[ref]
	if g != nil && g.size != size {
		s.mu.Unlock()
		return nil, "BAD_REQUEST"
	}
	if g == nil {
		if offset != 0 {
			s.mu.Unlock()
			return nil, "NOT_STARTED"
		}
		if len(s.files) >= streamFiles {
			s.dropOldest()
		}
		g = s.start(ref, size, fetch)
	}
	s.mu.Unlock()

	data, code := g.part(ctx, offset)
	if code != "" || offset+int64(len(data)) >= size {
		s.drop(ref, g)
	}
	if code != "" {
		return nil, code
	}
	return map[string]any{"data": base64.StdEncoding.EncodeToString(data), "size": size}, ""
}

func (s *streams) start(ref string, size int64, fetch func(context.Context, *growing) string) *growing {
	g := newGrowing(size)
	ctx, cancel := context.WithTimeout(context.Background(), streamFor)
	g.cancel = cancel
	s.files[ref] = g
	g.idle = time.AfterFunc(streamIdle, func() { s.checkIdle(ref, g) })
	go func() {
		defer cancel()
		code := "DOWNLOAD_FAILED"
		defer func() {
			_ = recover() // a broken file must not end the helper
			g.finish(code)
		}()
		code = fetch(ctx, g)
	}()
	return g
}

func (s *streams) checkIdle(ref string, g *growing) {
	g.mu.Lock()
	left := streamIdle - time.Since(g.asked)
	g.mu.Unlock()
	if left > 0 {
		g.idle.Reset(left)
		return
	}
	s.drop(ref, g)
}

// drop forgets a file and stops fetching it.
func (s *streams) drop(ref string, g *growing) {
	s.mu.Lock()
	if s.files[ref] == g {
		delete(s.files, ref)
	}
	s.mu.Unlock()
	g.cancel()
	g.idle.Stop()
	g.finish("DOWNLOAD_FAILED")
}

// dropOldest makes room; called with s.mu held.
func (s *streams) dropOldest() {
	oldest := ""
	var at time.Time
	for ref, g := range s.files {
		g.mu.Lock()
		asked := g.asked
		g.mu.Unlock()
		if oldest == "" || asked.Before(at) {
			oldest, at = ref, asked
		}
	}
	if g := s.files[oldest]; g != nil {
		delete(s.files, oldest)
		g.cancel()
		g.idle.Stop()
		go g.finish("DOWNLOAD_FAILED")
	}
}

// opener decrypts AES-256-CBC as it comes in, into a growing file, and checks the HMAC-SHA256 at its end. The
// encrypted file is [IV] ciphertext MAC: an IV not known beforehand is read from its start (Signal); macLen is how
// much of the MAC is there (WhatsApp keeps 10 bytes). Padding and anything past the file's size is dropped.
type opener struct {
	out    *growing
	key    []byte
	iv     []byte
	macLen int

	mode cipher.BlockMode
	mac  hash.Hash
	tail []byte // not decrypted yet: at least the MAC, and an unfinished block
	at   int64  // plaintext so far, padding included
	last [aes.BlockSize]byte
}

func newOpener(out *growing, key, macKey, iv []byte, macLen int) (*opener, error) {
	if len(key) != 32 || len(macKey) != 32 || iv != nil && len(iv) != aes.BlockSize || macLen < 10 || macLen > sha256.Size {
		return nil, errors.New("bad key")
	}
	o := &opener{out: out, key: key, iv: iv, macLen: macLen, mac: hmac.New(sha256.New, macKey)}
	if iv != nil {
		o.begin(iv)
	}
	return o, nil
}

func (o *opener) begin(iv []byte) {
	block, _ := aes.NewCipher(o.key) // 32 bytes, checked above
	o.mode = cipher.NewCBCDecrypter(block, iv)
	o.mac.Write(iv)
}

// restart: the fetch begins again from the first byte.
func (o *opener) restart() {
	o.mode, o.tail, o.at = nil, nil, 0
	o.mac.Reset()
	if o.iv != nil {
		o.begin(o.iv)
	}
}

func (o *opener) Write(b []byte) (int, error) {
	o.tail = append(o.tail, b...)
	if o.mode == nil {
		if len(o.tail) < aes.BlockSize {
			return len(b), nil
		}
		o.begin(o.tail[:aes.BlockSize])
		o.tail = o.tail[aes.BlockSize:]
	}
	if n := (len(o.tail) - o.macLen) / aes.BlockSize * aes.BlockSize; n > 0 {
		o.mac.Write(o.tail[:n])
		plain := make([]byte, n)
		o.mode.CryptBlocks(plain, o.tail[:n])
		copy(o.last[:], plain[n-aes.BlockSize:])
		o.tail = append([]byte(nil), o.tail[n:]...)
		at := o.at
		o.at += int64(n)
		if at < o.out.size {
			if err := o.out.writeAt(plain[:min(int64(n), o.out.size-at)], at); err != nil {
				return 0, err
			}
		}
	}
	return len(b), nil
}

// check: all came in, the MAC is right, and there is as much of the file as said. exact asks that nothing but the
// padding follows the file (Signal pads files with zeros to hide their size, so there more may follow).
func (o *opener) check(exact bool) error {
	if o.mode == nil || o.at == 0 || len(o.tail) != o.macLen {
		return errors.New("the file is cut off")
	}
	if !hmac.Equal(o.mac.Sum(nil)[:o.macLen], o.tail) {
		return errors.New("the file's signature does not match")
	}
	pad := int64(o.last[aes.BlockSize-1])
	if pad < 1 || pad > aes.BlockSize {
		return errors.New("bad padding")
	}
	if size := o.at - pad; size < o.out.size || exact && size != o.out.size {
		return errors.New("the file's size is not what was said")
	}
	return nil
}

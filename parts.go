package main

import (
	"encoding/base64"
	"sync"
	"time"
)

// A received file goes to AstraChat in parts: one answer carries at most downloadPart bytes, and AstraChat asks for
// the rest by "offset". A whole film of up to maxDownload bytes in one line would need several times its size in
// memory on both sides (base64 and the copies around it), which a phone may not have.
const (
	maxDownload  = 100 << 20 // AttachmentRules.MaxReceivedBytes
	downloadPart = 4 << 20   // AttachmentRules.DownloadPartBytes
	keptFor      = 3 * time.Minute
	keptFiles    = 2
)

type keptFile struct {
	data  []byte
	until time.Time
}

// parts keeps a file fetched for AstraChat until its last part is asked for (or a few minutes pass), so the next
// parts do not fetch it again. Only a couple are kept: a film is asked for when it is opened, one at a time.
type parts struct {
	mu    sync.Mutex
	files map[string]keptFile
	now   func() time.Time
}

var received = &parts{files: map[string]keptFile{}, now: time.Now}

// kept: the file fetched before under ref, or nil when it is not kept (any more).
func (p *parts) kept(ref string) []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sweep()
	return p.files[ref].data
}

// answer: the part of data from offset, with the whole size; false for an offset outside the file. The file is kept
// while parts after this one remain and forgotten with the last.
func (p *parts) answer(ref string, data []byte, offset int64) (map[string]any, bool) {
	size := int64(len(data))
	if offset < 0 || offset >= size {
		return nil, false
	}
	end := min(offset+downloadPart, size)
	p.mu.Lock()
	p.sweep()
	if end < size {
		if _, known := p.files[ref]; !known && len(p.files) >= keptFiles {
			p.dropOldest()
		}
		p.files[ref] = keptFile{data: data, until: p.now().Add(keptFor)}
	} else {
		delete(p.files, ref)
	}
	p.mu.Unlock()
	return map[string]any{"data": base64.StdEncoding.EncodeToString(data[offset:end]), "size": size}, true
}

func (p *parts) sweep() {
	now := p.now()
	for ref, f := range p.files {
		if now.After(f.until) {
			delete(p.files, ref)
		}
	}
}

func (p *parts) dropOldest() {
	oldest := ""
	for ref, f := range p.files {
		if oldest == "" || f.until.Before(p.files[oldest].until) {
			oldest = ref
		}
	}
	delete(p.files, oldest)
}

// A file to send that is larger than one part comes the other way the same way: "upload" parts in order under a name
// AstraChat chose, then "sendMedia" names it by "upload" instead of carrying "data".
const (
	maxMedia    = 100 << 20 // AttachmentRules.MaxFileBytes: the largest file sent
	uploadFor   = 10 * time.Minute
	uploadFiles = 2
)

type upload struct {
	data  []byte
	size  int64
	until time.Time
}

type uploads struct {
	mu    sync.Mutex
	files map[string]*upload
	now   func() time.Time
}

var sending = &uploads{files: map[string]*upload{}, now: time.Now}

// validUpload: AstraChat's names are 32 hex digits; nothing else is accepted.
func validUpload(name string) bool {
	if len(name) != 32 {
		return false
	}
	for _, c := range name {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// add takes the part of a file to send that starts at offset; false when it does not follow the parts before it,
// or the file would be larger than said or than maxMedia. A first part (offset 0) starts the file anew.
func (u *uploads) add(name string, size, offset int64, part []byte) bool {
	if !validUpload(name) || size <= 0 || size > maxMedia || len(part) == 0 || len(part) > downloadPart {
		return false
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	u.sweep()
	f := u.files[name]
	if offset == 0 {
		if f == nil && len(u.files) >= uploadFiles {
			u.dropOldest()
		}
		f = &upload{data: make([]byte, 0, size), size: size}
		u.files[name] = f
	}
	if f == nil || f.size != size || int64(len(f.data)) != offset || offset+int64(len(part)) > size {
		delete(u.files, name)
		return false
	}
	f.data = append(f.data, part...)
	f.until = u.now().Add(uploadFor)
	return true
}

// take: the whole file sent under name, forgotten from then on; nil when it is not (all) there.
func (u *uploads) take(name string) []byte {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.sweep()
	f := u.files[name]
	delete(u.files, name)
	if f == nil || int64(len(f.data)) != f.size {
		return nil
	}
	return f.data
}

func (u *uploads) sweep() {
	now := u.now()
	for name, f := range u.files {
		if now.After(f.until) {
			delete(u.files, name)
		}
	}
}

func (u *uploads) dropOldest() {
	oldest := ""
	for name, f := range u.files {
		if oldest == "" || f.until.Before(u.files[oldest].until) {
			oldest = name
		}
	}
	delete(u.files, oldest)
}

// mediaData: the file a "sendMedia" carries, in "data" (base64) or sent before under "upload"; nil when neither holds one.
func mediaData(data, name string) []byte {
	if name != "" {
		return sending.take(name)
	}
	if len(data) > maxMedia/3*4+4 {
		return nil
	}
	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil || len(decoded) == 0 || len(decoded) > maxMedia {
		return nil
	}
	return decoded
}

package tier

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"lux.network/zap"
)

// Key is the 32 byte key that seals an organization's archive, from KMS.
type Key func(ctx context.Context, org string) ([]byte, error)

// Files holds archive files. Names are slash separated. An S3 bucket or a folder
// serves.
type Files interface {
	Put(ctx context.Context, name string, data []byte) error
	Get(ctx context.Context, name string) ([]byte, error)
	Delete(ctx context.Context, name string) error // of an absent file is not an error
	List(ctx context.Context, prefix string) ([]File, error)
}

// File is one stored file and when it was written.
type File struct {
	Name string
	Time time.Time
}

// An archive file is a ZAP message, a list of {id, record}, compressed then
// sealed with AES-256-GCM. Its name is <org digest>/<kind>/<digest>, and the
// organization and kind are authenticated with it, so a file cannot be read as
// another's.

func (s *Store) seal(ctx context.Context, org string) (cipher.AEAD, error) {
	if s.files == nil || s.key == nil {
		return nil, errors.New("tier: no archive is set")
	}
	key, err := s.key(ctx, org)
	if err != nil {
		return nil, err
	}
	if len(key) != 32 {
		return nil, errors.New("tier: the key must be 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func pack(records map[string][]byte) []byte {
	b := zap.NewBuilder(1 << 16)
	var at []int
	for id, doc := range records {
		o := b.StartObject(16)
		o.SetBytes(0, []byte(id))
		o.SetBytes(8, doc)
		at = append(at, o.Finish())
	}
	list := b.StartList(4)
	for _, pos := range at {
		list.AddObjectPtr(pos)
	}
	off, n := list.Finish()
	root := b.StartObject(8)
	root.SetList(0, off, n)
	root.FinishAsRoot()
	return b.Finish()
}

func unpack(raw []byte) (map[string][]byte, error) {
	msg, err := zap.Parse(raw)
	if err != nil {
		return nil, err
	}
	list := msg.Root().ListStride(0, 4)
	records := make(map[string][]byte, list.Len())
	for i := range list.Len() {
		o := list.ObjectPtr(i)
		if o.IsNull() {
			return nil, ErrCorrupt
		}
		records[string(o.Bytes(0))] = slices.Clone(o.Bytes(8))
	}
	return records, nil
}

// write files records and returns the file's name.
func (s *Store) write(ctx context.Context, org, kind string, records map[string][]byte) (string, error) {
	aead, err := s.seal(ctx, org)
	if err != nil {
		return "", err
	}
	var zipped bytes.Buffer
	z := gzip.NewWriter(&zipped)
	if _, err := z.Write(pack(records)); err != nil {
		return "", err
	}
	if err := z.Close(); err != nil {
		return "", err
	}
	sealed := aead.Seal(nil, nil, zipped.Bytes(), []byte(org+"\x00"+kind))
	name := digest([]byte(org)) + "/" + kind + "/" + digest(sealed)
	return name, s.files.Put(ctx, name, sealed)
}

func (s *Store) forgetCache() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.name, s.cache = "", nil
}

// open reads a file's records. The last file opened is held, since records that
// moved together are mostly read together.
func (s *Store) open(ctx context.Context, org, kind, name string) (map[string][]byte, error) {
	s.mu.Lock()
	held, cached := s.name, s.cache
	s.mu.Unlock()
	if held == name {
		return cached, nil
	}
	aead, err := s.seal(ctx, org)
	if err != nil {
		return nil, err
	}
	sealed, err := s.files.Get(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("tier: read %s: %w", name, err)
	}
	zipped, err := aead.Open(nil, nil, sealed, []byte(org+"\x00"+kind))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCorrupt, err)
	}
	z, err := gzip.NewReader(bytes.NewReader(zipped))
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(z)
	if err != nil {
		return nil, err
	}
	records, err := unpack(raw)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.name, s.cache = name, records
	s.mu.Unlock()
	return records, nil
}

// Dir is Files in a folder.
type Dir string

func (d Dir) path(name string) (string, error) {
	if !filepath.IsLocal(name) {
		return "", fmt.Errorf("tier: file name %q leaves the folder", name)
	}
	return filepath.Join(string(d), name), nil
}

// Put writes to a temporary name, syncs, then renames, so a named file is whole.
func (d Dir) Put(_ context.Context, name string, data []byte) error {
	path, err := d.path(name)
	if err != nil {
		return err
	}
	folder := filepath.Dir(path)
	if err := os.MkdirAll(folder, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(folder, "tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err = errors.Join(err, tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	f, err := os.Open(folder)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (d Dir) Get(_ context.Context, name string) ([]byte, error) {
	path, err := d.path(name)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

func (d Dir) Delete(_ context.Context, name string) error {
	path, err := d.path(name)
	if err != nil {
		return err
	}
	if err := os.Remove(path); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func (d Dir) List(_ context.Context, prefix string) ([]File, error) {
	var out []File
	err := filepath.WalkDir(string(d), func(path string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		name, err := filepath.Rel(string(d), path)
		if err != nil {
			return err
		}
		if name = filepath.ToSlash(name); !strings.HasPrefix(name, prefix) {
			return nil
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		out = append(out, File{Name: name, Time: info.ModTime()})
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		err = nil
	}
	return out, err
}

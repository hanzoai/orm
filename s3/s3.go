// Package s3 keeps the ORM's archive files in a bucket. The files arrive
// already sealed.
package s3

import (
	"bytes"
	"context"
	"io"
	"strings"

	client "github.com/hanzos3/go"

	"hanzo.ai/orm/tier"
)

// Files is tier.Files over one bucket, under a prefix.
type Files struct {
	client         *client.Client
	bucket, prefix string
}

var _ tier.Files = Files{}

// New returns Files in bucket under prefix, such as "iam/".
func New(c *client.Client, bucket, prefix string) Files {
	return Files{client: c, bucket: bucket, prefix: prefix}
}

func (f Files) Put(ctx context.Context, name string, data []byte) error {
	_, err := f.client.PutObject(ctx, f.bucket, f.prefix+name, bytes.NewReader(data), int64(len(data)), client.PutObjectOptions{})
	return err
}

func (f Files) Get(ctx context.Context, name string) ([]byte, error) {
	o, err := f.client.GetObject(ctx, f.bucket, f.prefix+name, client.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer o.Close()
	return io.ReadAll(o)
}

func (f Files) Delete(ctx context.Context, name string) error {
	return f.client.RemoveObject(ctx, f.bucket, f.prefix+name, client.RemoveObjectOptions{})
}

func (f Files) List(ctx context.Context, prefix string) ([]tier.File, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var out []tier.File
	for o := range f.client.ListObjects(ctx, f.bucket, client.ListObjectsOptions{Prefix: f.prefix + prefix, Recursive: true}) {
		if o.Err != nil {
			return nil, o.Err
		}
		out = append(out, tier.File{Name: strings.TrimPrefix(o.Key, f.prefix), Time: o.LastModified})
	}
	return out, nil
}

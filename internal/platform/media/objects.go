// Package media provides private, immutable object storage. No object URLs are
// issued to clients. Both implementations verify whole-object integrity.
package media

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	p "qingbook/internal/platform"
)

const MaxObject = 32 << 20

var validKey = regexp.MustCompile("^[a-f0-9]{64}$")

type Objects interface {
	Put(ctx context.Context, data []byte) (string, error)
	Get(ctx context.Context, key string) ([]byte, error)
}
type Local string

func (l Local) Put(ctx context.Context, data []byte) (string, error) {
	if len(data) > MaxObject {
		return "", p.Invalid
	}
	if err := os.MkdirAll(string(l), 0o700); err != nil {
		return "", err
	}
	key := p.Hash(data)
	f, err := os.CreateTemp(string(l), ".upload-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return "", err
	}
	if closeErr != nil {
		return "", closeErr
	}
	return key, os.Rename(f.Name(), filepath.Join(string(l), key))
}

func (l Local) Get(ctx context.Context, key string) ([]byte, error) {
	if !validKey.MatchString(key) {
		return nil, p.Invalid
	}
	f, err := os.Open(filepath.Join(string(l), key))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return read(f, key)
}

func read(r io.Reader, key string) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, MaxObject+1))
	if err != nil {
		return nil, err
	}
	if len(b) > MaxObject || p.Hash(b) != key {
		return nil, errors.New("object checksum mismatch")
	}
	return b, nil
}

type S3 struct {
	client *minio.Client
	bucket string
}

func NewS3(endpoint, access, secret, bucket string, tls bool) (*S3, error) {
	if access == "" || secret == "" || bucket == "" {
		return nil, errors.New("missing object storage settings")
	}
	client, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(access, secret, ""), Secure: tls})
	return &S3{client, bucket}, err
}

func (s *S3) Put(ctx context.Context, data []byte) (string, error) {
	if len(data) > MaxObject {
		return "", p.Invalid
	}
	key := p.Hash(data)
	_, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{ContentType: "application/octet-stream"})
	return key, err
}

func (s *S3) Get(ctx context.Context, key string) ([]byte, error) {
	if !validKey.MatchString(key) {
		return nil, p.Invalid
	}
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()
	return read(obj, key)
}

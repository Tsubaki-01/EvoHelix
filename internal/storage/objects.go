package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

var (
	ErrExists   = errors.New("object already exists")
	ErrNotFound = errors.New("object not found")
)

// JSONKey builds an object key from a trusted prefix and a single external ID.
func JSONKey(prefix, id string) (string, error) {
	if id == "" || strings.Contains(id, "..") || strings.ContainsAny(id, `/\`) ||
		strings.IndexFunc(id, func(r rune) bool { return r <= ' ' || r == 0x7f }) >= 0 {
		return "", errors.New("invalid object ID")
	}
	return prefix + id + ".json", nil
}

type MinIOConfig struct {
	Addr     string
	User     string
	Password string
	Bucket   string
}

func MinIOConfigFromEnv() MinIOConfig {
	return MinIOConfig{
		Addr:     platform.Env("MINIO_ADDR", "localhost:9000"),
		User:     platform.Env("MINIO_USER", "evohelix"),
		Password: platform.Env("MINIO_PASSWORD", "evohelix-local"),
		Bucket:   platform.Env("MINIO_BUCKET", "evohelix"),
	}
}

// Objects wraps a MinIO bucket with conditional-create and streaming helpers.
type Objects struct {
	client *minio.Client
	bucket string
}

func OpenObjects(cfg MinIOConfig) (*Objects, error) {
	client, err := minio.New(cfg.Addr, &minio.Options{
		Creds:        credentials.NewStaticV4(cfg.User, cfg.Password, ""),
		Region:       "us-east-1",
		BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		return nil, err
	}
	return &Objects{client: client, bucket: cfg.Bucket}, nil
}

func (o *Objects) Get(ctx context.Context, key string) ([]byte, error) {
	obj, err := o.client.GetObject(ctx, o.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer obj.Close()

	body, err := io.ReadAll(obj)
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return nil, fmt.Errorf("%s: %w", key, ErrNotFound)
	}
	return body, err
}

func (o *Objects) Put(ctx context.Context, key string, body []byte) error {
	return o.StreamPut(ctx, key, bytes.NewReader(body), int64(len(body)))
}

func (o *Objects) StreamPut(ctx context.Context, key string, reader io.Reader, size int64) error {
	_, err := o.client.PutObject(ctx, o.bucket, key, reader, size, minio.PutObjectOptions{})
	return err
}

// Create publishes an immutable object via S3 If-None-Match: * precondition.
func (o *Objects) Create(ctx context.Context, key string, body []byte) error {
	opts := minio.PutObjectOptions{DisableMultipart: true}
	opts.SetMatchETagExcept("*")
	_, err := o.client.PutObject(ctx, o.bucket, key, bytes.NewReader(body), int64(len(body)), opts)
	if minio.ToErrorResponse(err).StatusCode == http.StatusPreconditionFailed {
		return fmt.Errorf("%s: %w", key, ErrExists)
	}
	return err
}

func (o *Objects) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	for obj := range o.client.ListObjects(ctx, o.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return nil, obj.Err
		}
		keys = append(keys, obj.Key)
	}
	return keys, nil
}

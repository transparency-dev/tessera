// Copyright 2024 The Tessera authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path"
	"strings"

	gcs "cloud.google.com/go/storage"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/google/go-cmp/cmp"
	"github.com/transparency-dev/tessera/internal/otel"
	"go.opentelemetry.io/otel/trace"
	"gocloud.dev/blob"
	"gocloud.dev/gcerrors"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/status"
)

// blobStore stores and retrieves objects via a caller-owned gocloud.dev/blob.Bucket.
//
// The driver behind bucket must enforce WriterOptions.IfNotExist atomically
// across all concurrent writers (gcsblob and s3blob delegate this to the server
// via x-goog-if-generation-match and If-None-Match; memblob arbitrates it under
// a bucket-wide lock for single-process tests). fileblob is not safe for
// multi-instance logs: its IfNotExist check uses os.Stat + os.Rename behind an
// in-process mutex, so separate processes can overwrite each other.
type blobStore struct {
	bucket       *blob.Bucket
	bucketPrefix string
}

func newBlobStore(bucket *blob.Bucket, bucketPrefix string) *blobStore {
	return &blobStore{
		bucket:       bucket,
		bucketPrefix: bucketPrefix,
	}
}

func (s *blobStore) objectName(obj string) string {
	if s.bucketPrefix != "" {
		return path.Join(s.bucketPrefix, obj)
	}
	return obj
}

// getObject returns the object's data, wrapping os.ErrNotExist when the object
// is absent.
func (s *blobStore) getObject(ctx context.Context, obj string) ([]byte, error) {
	objName := s.objectName(obj)

	d, err := s.bucket.ReadAll(ctx, objName)
	if err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("getObject: object %q not found: %w", objName, os.ErrNotExist)
		}
		return nil, fmt.Errorf("getObject: failed to read object %q: %w", objName, err)
	}
	return d, nil
}

// isNotFound reports whether err indicates a missing object rather than a
// missing bucket, permission error, proxy 404, redirect, or transport failure.
//
// Callers treat os.ErrNotExist as authoritative (getTiles returns a nil tile;
// ReadCheckpoint treats the log as empty and triggers a forced integration).
// gocloud.dev's own gcerrors.NotFound folds in conditions that must not be
// treated as an absent object: s3blob maps NoSuchBucket,
// ObjectNotInActiveTierError, and unmodelled HTTP 301 responses to NotFound,
// and gcsblob maps ErrBucketNotExist and HTTP 403 to NotFound.
//
// For GCS and S3 errors we therefore trust only typed object-missing signals
// (which also means this package links cloud.google.com/go/storage and the S3
// SDK error types). Other drivers such as memblob fall through to
// gcerrors.Code; callers using drivers outside gcsblob, s3blob, and memblob
// should verify their ErrorCode mapping first.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}

	if errors.Is(err, gcs.ErrObjectNotExist) {
		return true
	}
	if errors.Is(err, gcs.ErrBucketNotExist) {
		return false
	}
	var gapiErr *googleapi.Error
	if errors.As(err, &gapiErr) {
		return false
	}
	if _, ok := status.FromError(err); ok {
		return false
	}

	var noSuchKey *s3types.NoSuchKey
	if errors.As(err, &noSuchKey) {
		return true
	}
	var notFound *s3types.NotFound
	if errors.As(err, &notFound) {
		return true
	}
	// Match only explicit NoSuchKey here, not generic "NotFound": aws-sdk-go-v2
	// synthesizes smithy.GenericAPIError{Code: "NotFound"} from HTTP 404 status
	// text on non-XML responses (such as a proxy 404), whereas real HeadObject
	// 404s deserialize to *s3types.NotFound above.
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode() != "" {
		return apiErr.ErrorCode() == "NoSuchKey"
	}
	var respErr *awshttp.ResponseError
	if errors.As(err, &respErr) {
		return false
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return false
	}

	return gcerrors.Code(err) == gcerrors.NotFound
}

func (s *blobStore) setObject(ctx context.Context, objName string, data []byte, contType string, cacheControl string) error {
	name := s.objectName(objName)

	if err := s.bucket.WriteAll(ctx, name, data, &blob.WriterOptions{
		ContentType:                 contType,
		CacheControl:                cacheControl,
		DisableContentTypeDetection: contType == "",
	}); err != nil {
		return fmt.Errorf("failed to write object %q: %w", name, err)
	}
	return nil
}

// setObjectIfNoneMatch writes the object only if no object exists at objName.
// On any write error while ctx is still live, it reads the object back and
// treats byte-identical existing content as idempotent success rather than
// relying on driver-specific precondition error classification.
func (s *blobStore) setObjectIfNoneMatch(ctx context.Context, objName string, data []byte, contType string, cacheControl string) error {
	name := s.objectName(objName)

	err := s.bucket.WriteAll(ctx, name, data, &blob.WriterOptions{
		IfNotExist:                  true,
		ContentType:                 contType,
		CacheControl:                cacheControl,
		DisableContentTypeDetection: contType == "",
	})
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return fmt.Errorf("failed to write object %q: %w", name, err)
	}

	existing, gErr := s.getObject(ctx, objName)
	if gErr != nil {
		return fmt.Errorf("failed to write object %q: %w (readback to check for an idempotent rewrite also failed: %v)", name, err, gErr)
	}
	if !bytes.Equal(existing, data) {
		slog.ErrorContext(ctx, "Resource non-idempotent write", slog.String("objname", name), slog.String("diff", cmp.Diff(existing, data)))
		return fmt.Errorf("failed to write object %q: %w (stored content differs from the data to-be-written)", name, err)
	}

	slog.DebugContext(ctx, "setObjectIfNoneMatch: identical resource already exists. Continuing", slog.String("objname", name))
	return nil
}

// deleteObjectsWithPrefix deletes all objects under objPrefix, ignoring
// objects that are already gone by the time Delete runs.
func (s *blobStore) deleteObjectsWithPrefix(ctx context.Context, objPrefix string) error {
	return otel.TraceErr(ctx, "tessera.storage.objstore.deleteObject", tracer, func(ctx context.Context, span trace.Span) error {
		prefix := s.objectName(objPrefix)
		if strings.HasSuffix(objPrefix, "/") && !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}
		span.SetAttributes(objectPathKey.String(prefix))

		var errs []error
		it := s.bucket.List(&blob.ListOptions{Prefix: prefix})
		for {
			obj, err := it.Next(ctx)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to list objects with prefix %q: %w", prefix, err))
				break
			}
			slog.DebugContext(ctx, "Deleting object", slog.String("key", obj.Key))
			if err := s.bucket.Delete(ctx, obj.Key); err != nil && !isNotFound(err) {
				errs = append(errs, fmt.Errorf("failed to delete object %q: %w", obj.Key, err))
			}
		}
		return errors.Join(errs...)
	})
}

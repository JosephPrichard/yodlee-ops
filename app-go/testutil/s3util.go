package testutil

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"testing"
	"yodleeops/infra"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/testing/protocmp"
)

type WantObject[JSON any] struct {
	Bucket infra.Bucket
	Key    string
	Value  JSON
}

func AssertObjects[JSON any](t *testing.T, s3Client *infra.S3Client, objects []WantObject[JSON], opts ...cmp.Option) {
	t.Helper()

	opts = append([]cmp.Option{protocmp.Transform()}, opts...)
	for _, object := range objects {
		assertObject(t, s3Client, object, opts...)
	}
}

func assertObject[JSON any](t *testing.T, s3Client *infra.S3Client, object WantObject[JSON], opts ...cmp.Option) {
	resp, err := s3Client.GetObject(context.Background(), &s3.GetObjectInput{
		Bucket: object.Bucket.StringPtr(),
		Key:    aws.String(object.Key),
	})
	require.NoError(t, err)
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	t.Logf("got object %s/%s (%d bytes)", object.Bucket, object.Key, len(bodyBytes))

	gzipReader, err := gzip.NewReader(bytes.NewReader(bodyBytes))
	require.NoError(t, err)
	defer gzipReader.Close()

	var s3Value JSON
	require.NoError(t, json.NewDecoder(gzipReader).Decode(&s3Value))

	Equal(t, object.Value, s3Value, opts...)
}

type WantKey struct {
	Bucket infra.Bucket
	Key    string
}

func GetAllKeys(t *testing.T, s3Client infra.S3Client) []WantKey {
	var keys []WantKey

	for _, bucket := range []infra.Bucket{
		s3Client.CnctBucket,
		s3Client.AcctBucket,
		s3Client.TxnBucket,
		s3Client.HoldBucket,
	} {
		paginator := s3.NewListObjectsV2Paginator(s3Client.S3API, &s3.ListObjectsV2Input{Bucket: bucket.StringPtr()})

		for paginator.HasMorePages() {
			page, err := paginator.NextPage(context.Background())
			require.NoError(t, err)
			for _, obj := range page.Contents {
				if obj.Key == nil {
					continue
				}
				keys = append(keys, WantKey{Bucket: bucket, Key: *obj.Key})
			}
		}
	}

	return keys
}

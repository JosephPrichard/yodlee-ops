package testutil

import (
	"bytes"
	"testing"
	"yodleeops/infra"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

type BucketMember struct {
	Bucket infra.Bucket
	Key    string
}

func SeedS3Buckets(t *testing.T, s3Client *s3.Client, members []BucketMember) {
	// NOTE: Clear all objects already in the bucket and Delete the bucket
	// Believe it or not, this is the only way to accomplish this
	for _, bucket := range []infra.Bucket{
		infra.LocalCnctBucket,
		infra.LocalAcctBucket,
		infra.LocalHoldBucket,
		infra.LocalTxnBucket,
	} {
		paginator := s3.NewListObjectVersionsPaginator(s3Client, &s3.ListObjectVersionsInput{
			Bucket: bucket.StringPtr(),
		})

		for paginator.HasMorePages() {
			output, err := paginator.NextPage(t.Context())
			require.NoError(t, err)

			// collect object identifiers (key and version ID) for deletion
			var objectIdentifiers []types.ObjectIdentifier
			for _, object := range output.Versions {
				objectIdentifiers = append(objectIdentifiers, types.ObjectIdentifier{
					Key:       object.Key,
					VersionId: object.VersionId,
				})
			}
			for _, marker := range output.DeleteMarkers {
				objectIdentifiers = append(objectIdentifiers, types.ObjectIdentifier{
					Key:       marker.Key,
					VersionId: marker.VersionId,
				})
			}
			if len(objectIdentifiers) == 0 {
				continue
			}

			deleteInput := &s3.DeleteObjectsInput{
				Bucket: bucket.StringPtr(),
				Delete: &types.Delete{
					Objects: objectIdentifiers,
					Quiet:   aws.Bool(true), // Set to true to only return errors in the response
				},
			}
			_, err = s3Client.DeleteObjects(t.Context(), deleteInput)
			require.NoError(t, err)
		}
	}

	// seed the bucket with data to test deletions AND to ensure that inserts handle existing keys properly
	// "body" can be anything because insertion does not look at this information
	for _, m := range members {
		_, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: m.Bucket.StringPtr(),
			Key:    aws.String(m.Key),
			Body:   bytes.NewReader([]byte("test")),
		})
		require.NoError(t, err)
	}
}

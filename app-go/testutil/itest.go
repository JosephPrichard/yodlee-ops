package testutil

import (
	"context"
	"testing"
	"yodleeops/storage"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const LocalstackContURL = "http://localhost:40566"

var AWSConfig = storage.Config{
	AwsDefaultRegion: "us-east-1",
	IsLocal:          true,
	CnctBucket:       "cnct-bucket",
	AcctBucket:       "acct-bucket",
	HoldBucket:       "hold-bucket",
	TxnBucket:        "txn-bucket",
}

func NewVirtualS3Client(t *testing.T) storage.S3Client {
	config := AWSConfig
	config.AwsEndpoint = LocalstackContURL

	s3Sdk := storage.NewS3SDK(config)
	s3Client := storage.NewS3Client(config, s3Sdk)

	for _, bucket := range []storage.Bucket{
		s3Client.CnctBucket,
		s3Client.AcctBucket,
		s3Client.TxnBucket,
		s3Client.HoldBucket,
	} {
		if _, err := s3Sdk.CreateBucket(context.Background(), &s3.CreateBucketInput{
			Bucket: bucket.String(),
		}); err != nil {
			t.Fatalf("failed to create bucket %s: %v", bucket, err)
		}
	}

	SeedS3Buckets(t, s3Sdk, s3Client.Buckets)

	return s3Client
}

package testutil

import (
	"context"
	"testing"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const LocalstackContURL = "http://localhost:40566"

var KafkaContBrokers = []string{"localhost:19092"}
var DefaultConfig = infra.Config{
	ActiveProfile:    infra.ProfileLocal,
	AwsDefaultRegion: "us-east-1",
	AwsEndpoint:      LocalstackContURL,
	KafkaBrokers:     KafkaContBrokers,
}

func NewVirtualS3Client(t *testing.T, preconditions []BucketMember) infra.S3Client {
	config := DefaultConfig

	s3Sdk := infra.NewS3SDK(config)
	s3Client := infra.NewS3Client(config, s3Sdk)

	for _, bucket := range []infra.Bucket{
		infra.LocalCnctBucket,
		infra.LocalAcctBucket,
		infra.LocalTxnBucket,
		infra.LocalHoldBucket,
	} {
		if _, err := s3Sdk.CreateBucket(context.Background(), &s3.CreateBucketInput{
			Bucket: bucket.StringPtr(),
		}); err != nil {
			t.Fatalf("failed to create bucket %s: %v", bucket, err)
		}
	}

	SeedS3Buckets(t, s3Sdk, preconditions)
	return s3Client
}

func NewMockKafkaProducer(t *testing.T) *saramaMocks.AsyncProducer {
	mockProducerConfig := sarama.NewConfig()
	mockProducerConfig.Producer.Return.Successes = true
	mockProducerConfig.Producer.Return.Errors = true
	return saramaMocks.NewAsyncProducer(t, mockProducerConfig)
}

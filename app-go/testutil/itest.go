package testutil

import (
	"context"
	"testing"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

const LocalstackContURL = "http://localhost:40566"

var KafkaContBrokers = []string{"localhost:19092"}
var DefaultConfig = infra.Config{
	ActiveProfile: infra.ProfileLocal,

	AwsDefaultRegion: "us-east-1",
	AwsEndpoint:      LocalstackContURL,

	CnctBucket: "cnct-bucket",
	AcctBucket: "acct-bucket",
	HoldBucket: "hold-bucket",
	TxnBucket:  "txn-bucket",

	KafkaBrokers: KafkaContBrokers,
}

func NewVirtualS3Client(t *testing.T) infra.S3Client {
	config := DefaultConfig

	s3Sdk := infra.NewS3SDK(config)
	s3Client := infra.NewS3Client(config, s3Sdk)

	for _, bucket := range []infra.Bucket{
		s3Client.CnctBucket,
		s3Client.AcctBucket,
		s3Client.TxnBucket,
		s3Client.HoldBucket,
	} {
		if _, err := s3Sdk.CreateBucket(context.Background(), &s3.CreateBucketInput{
			Bucket: bucket.StringPtr(),
		}); err != nil {
			t.Fatalf("failed to create bucket %s: %v", bucket, err)
		}
	}

	SeedS3Buckets(t, s3Sdk, s3Client.Buckets)
	return s3Client
}

func NewTestKafkaConsumerConfig(t *testing.T) infra.ConsumerConfig {
	consumerConfig := infra.ConsumerConfig{
		CnctRefreshTopicGroupID:  uuid.NewString(),
		AcctRefreshTopicGroupID:  uuid.NewString(),
		HoldRefreshTopicGroupID:  uuid.NewString(),
		TxnRefreshTopicGroupID:   uuid.NewString(),
		CnctResponseTopicGroupID: uuid.NewString(),
		AcctResponseTopicGroupID: uuid.NewString(),
		HoldResponseTopicGroupID: uuid.NewString(),
		TxnResponseTopicGroupID:  uuid.NewString(),
		DeleteRetryTopicGroupID:  uuid.NewString(),
	}
	t.Logf("test consumer config: %+v", consumerConfig)
	return consumerConfig
}

func NewMockKafkaProducer(t *testing.T) *saramaMocks.AsyncProducer {
	mockProducerConfig := sarama.NewConfig()
	mockProducerConfig.Producer.Return.Successes = true
	mockProducerConfig.Producer.Return.Errors = true
	return saramaMocks.NewAsyncProducer(t, mockProducerConfig)
}

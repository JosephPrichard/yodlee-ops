package testutil

import (
	"context"
	"testing"
	"time"
	"uuid"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

const LocalstackContURL = "http://localhost:40566"

var KafkaContBrokers = []string{"localhost:19092"}
var DefaultAWsConfig = infra.Config{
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
	config := DefaultAWsConfig

	s3Sdk := infra.NewS3SDK(config)
	s3Client := infra.NewS3Client(config, s3Sdk)

	for _, bucket := range []infra.Bucket{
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

func NewVirtualKafkaConfig(t *testing.T) *sarama.Config {
	kafkaConfig := infra.NewKafkaConfig(DefaultAWsConfig)

	CreateKafkaTopics(t, infra.TopicList, kafkaConfig)

	return kafkaConfig
}

func NewVirtualKafkaConsumerConfig(t *testing.T) infra.ConsumerConfig {
	consumerConfig := infra.ConsumerConfig{
		CnctRefreshTopicGroupID:  uuid.New().String(),
		AcctRefreshTopicGroupID:  uuid.New().String(),
		HoldRefreshTopicGroupID:  uuid.New().String(),
		TxnRefreshTopicGroupID:   uuid.New().String(),
		CnctResponseTopicGroupID: uuid.New().String(),
		AcctResponseTopicGroupID: uuid.New().String(),
		HoldResponseTopicGroupID: uuid.New().String(),
		TxnResponseTopicGroupID:  uuid.New().String(),
		DeleteRetryTopicGroupID:  uuid.New().String(),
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

func WaitConsumerGroupsStart(t *testing.T, groupIDs []string, kafkaConfig *sarama.Config) {
	admin, err := sarama.NewClusterAdmin(KafkaContBrokers, kafkaConfig)
	if err != nil {
		t.Fatalf("await consumer: failed to create cluster admin: %v", err)
	}
	defer admin.Close()

	for {
		select {
		case <-time.After(time.Second):
			t.Log("await consumer: checking if groups are present")

			groupsMap, err := admin.ListConsumerGroups()
			require.NoError(t, err)

			isDoneStarting := true
			for _, group := range groupIDs {
				_, exists := groupsMap[group]
				if !exists {
					isDoneStarting = false
				}
			}

			if isDoneStarting {
				t.Logf("await consumer: %+v started consuming", groupIDs)
				return
			}
		case <-t.Context().Done():
			t.Fatalf("await consumer: timed out: %v", t.Context().Err())
		}
	}
}

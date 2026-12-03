package infra

import (
	"context"
	"log"
	"log/slog"

	"github.com/IBM/sarama"

	mskiam "github.com/aws/aws-msk-iam-sasl-signer-go/signer"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type S3Client struct {
	S3API
	PaginationLen *int32
	BucketsConfig
}

type S3API interface {
	PutObject(ctx context.Context, params *s3.PutObjectInput, optFns ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	ListObjectsV2(ctx context.Context, params *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
	DeleteObjects(ctx context.Context, params *s3.DeleteObjectsInput, optFns ...func(*s3.Options)) (*s3.DeleteObjectsOutput, error)
}

func NewS3SDK(cfg Config) *s3.Client {
	awsOpts := []func(*config.LoadOptions) error{
		config.WithRegion(cfg.AwsDefaultRegion),
	}
	if cfg.ActiveProfile == ProfileLocal {
		staticCreds := credentials.NewStaticCredentialsProvider("testing", "testing", "")
		awsOpts = append(awsOpts, config.WithCredentialsProvider(staticCreds))
		slog.Info("configured static localstack credentials provider", "credentials", staticCreds)
	} else {
		slog.Info("configured AWS IAM auth provider for s3 client")
	}

	awsCfg, err := config.LoadDefaultConfig(context.Background(), awsOpts...)
	if err != nil {
		log.Fatalf("failed to load S3 config: %v", err)
	}

	var s3Opts []func(*s3.Options)

	if cfg.AwsEndpoint != "" {
		s3Opts = append(s3Opts, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(cfg.AwsEndpoint)
			o.UsePathStyle = true
		})
	}

	s3Sdk := s3.NewFromConfig(awsCfg, s3Opts...)

	CreateBuckets(s3Sdk, BucketsConfigMap[cfg.ActiveProfile])

	return s3Sdk
}

func NewS3Client(config Config, s3Client *s3.Client) S3Client {
	return S3Client{
		S3API:         s3Client,
		PaginationLen: nil,
		BucketsConfig: BucketsConfigMap[config.ActiveProfile],
	}
}

func NewKafkaConfig(config Config) *sarama.Config {
	kafkaConfig := sarama.NewConfig()
	kafkaConfig.Version = sarama.V3_0_0_0 // using 3.5.1 in infra, this value just needs to be older.
	kafkaConfig.Producer.Return.Errors = true

	if config.ActiveProfile == ProfileLocal {
		slog.Info("configured kafka client without credentials")
	} else {
		kafkaConfig.Net.SASL.Enable = true
		kafkaConfig.Net.SASL.Mechanism = sarama.SASLTypeOAuth
		kafkaConfig.Net.SASL.TokenProvider = &IAMTokenProvider{config.AwsDefaultRegion}
		kafkaConfig.Net.TLS.Enable = true
		slog.Info("configured kafka client with AWS OAUTH IAM token provider")
	}

	return kafkaConfig
}

func NewKafkaProducer(kafkaBrokers []string, kafkaConfig *sarama.Config) sarama.AsyncProducer {
	producer, err := sarama.NewAsyncProducer(kafkaBrokers, kafkaConfig)
	if err != nil {
		log.Fatalf("failed to create kafka producer: %v", err)
	}
	go func() {
		for err := range producer.Errors() {
			slog.Error("failed to produce message", "err", err)
		}
	}()
	return producer
}

type IAMTokenProvider struct {
	region string
}

func (p *IAMTokenProvider) Token() (*sarama.AccessToken, error) {
	token, _, err := mskiam.GenerateAuthToken(context.Background(), p.region)
	if err != nil {
		return nil, err
	}
	return &sarama.AccessToken{Token: token}, nil
}

func CreateBuckets(s3Sdk *s3.Client, bucketsConfig BucketsConfig) {
	for _, bucket := range []Bucket{
		bucketsConfig.CnctBucket,
		bucketsConfig.AcctBucket,
		bucketsConfig.TxnBucket,
		bucketsConfig.HoldBucket,
	} {
		if _, err := s3Sdk.CreateBucket(context.Background(), &s3.CreateBucketInput{
			Bucket: bucket.StringPtr(),
		}); err != nil {
			slog.Warn("create buckets: failed to create bucket", "bucket", bucket, "error", err)
		}
	}
}

// CreateKafkaTopics is a script to create all topics on startup.
// This config is easier to manage than the auto create topics property, but it needs to be modified to support increasing partitions
func CreateKafkaTopics(config Config, kafkaConfig *sarama.Config) {
	admin, err := sarama.NewClusterAdmin(config.KafkaBrokers, kafkaConfig)
	if err != nil {
		log.Fatalf("create topics: failed to create cluster admin: %v", err)
	}
	defer admin.Close()

	consumerConfig := KafkaConfigMap[config.ActiveProfile]

	for _, topicConfig := range consumerConfig.TopicConfigs() {
		topic := topicConfig.Name
		topicDetail := &sarama.TopicDetail{
			NumPartitions:     topicConfig.Partitions,
			ReplicationFactor: topicConfig.Replication,
		}
		err := admin.CreateTopic(topic, topicDetail, false)
		if err != nil {
			slog.Warn("create topics: failed to create topic", "topic", topic, "error", err)
		}

		_ = admin.CreatePartitions(topic, topicConfig.Partitions, nil, false)
		if err != nil {
			slog.Warn("create topics: failed to create topic with partitions", "topic", topic, "topicConfig", topicConfig, "error", err)
		}

		slog.Info("create topics: success", "topic", topic, "kafkaConfig", kafkaConfig)
	}
}

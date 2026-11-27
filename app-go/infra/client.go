package infra

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"os"
	"strings"

	"github.com/IBM/sarama"

	mskiam "github.com/aws/aws-msk-iam-sasl-signer-go/signer"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

const (
	ProfileLocal = "LOCAL"
	ProfileTest  = "TEST"
	ProfileUat   = "UAT"
)

type Config struct {
	AwsEndpoint      string
	AwsDefaultRegion string

	ActiveProfile string

	KafkaBrokers []string

	CnctBucket string
	AcctBucket string
	HoldBucket string
	TxnBucket  string
}

func NewConfig() Config {
	envMap := make(map[string]string)
	for _, env := range os.Environ() {
		kv := strings.SplitN(env, "=", 2)
		if len(kv) != 2 {
			continue
		}
		envMap[kv[0]] = kv[1]
	}

	activeProfile := envMap["ACTIVE_PROFILE"]
	if activeProfile == "" {
		activeProfile = ProfileLocal
	}

	return Config{
		AwsEndpoint:      envMap["AWS_ENDPOINT"],
		AwsDefaultRegion: envMap["AWS_DEFAULT_REGION"],
		KafkaBrokers:     strings.Split(envMap["KAFKA_BROKERS"], ","),
		CnctBucket:       envMap["CNCT_BUCKET"],
		AcctBucket:       envMap["ACCT_BUCKET"],
		HoldBucket:       envMap["HOLD_BUCKET"],
		TxnBucket:        envMap["TXN_BUCKET"],
		ActiveProfile:    activeProfile,
	}
}

type S3Client struct {
	S3API
	PaginationLen *int32
	Buckets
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

	return s3.NewFromConfig(awsCfg, s3Opts...)
}

func NewS3Client(config Config, s3Client *s3.Client) S3Client {
	return S3Client{
		S3API:         s3Client,
		PaginationLen: nil,
		Buckets: Buckets{
			CnctBucket: Bucket(config.CnctBucket),
			AcctBucket: Bucket(config.AcctBucket),
			HoldBucket: Bucket(config.HoldBucket),
			TxnBucket:  Bucket(config.TxnBucket),
		},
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

// CreateKafkaTopics is a Script to create all topics on startup.
// This config is easier to manage than the auto create topics property, but it needs to be modified to support increasing partitions
func CreateKafkaTopics(serverConfig Config, kafkaConfig *sarama.Config) {
	admin, err := sarama.NewClusterAdmin(serverConfig.KafkaBrokers, kafkaConfig)
	if err != nil {
		log.Fatalf("create topics: failed to create cluster admin: %v", err)
	}
	defer admin.Close()

	for _, topic := range TopicList {
		kafkaConfig := TopicConfigs[serverConfig.ActiveProfile][topic]

		topicDetail := &sarama.TopicDetail{
			NumPartitions:     kafkaConfig.Partitions,
			ReplicationFactor: kafkaConfig.Replication,
		}
		err := admin.CreateTopic(string(topic), topicDetail, false)
		if err != nil {
			if errors.Is(err, sarama.ErrTopicAlreadyExists) {
				slog.Info("create topics: topic already exists", "topic", topic)
			} else {
				log.Fatalf("create topics: failed to create topic %s: %v", topic, err)
			}
		}

		err = admin.CreatePartitions(string(topic), kafkaConfig.Partitions, nil, false)
		if err != nil {
			log.Fatalf("create topics: failed to create topic %s partitions %d: %v", topic, kafkaConfig.Partitions, err)
		}

		slog.Info("create topics: success", "topic", topic, "kafkaConfig", kafkaConfig)
	}
}

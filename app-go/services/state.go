package svc

import (
	"context"
	"time"
	"yodleeops/infra"

	"github.com/IBM/sarama"
)

type State struct {
	S3Client             infra.S3Client
	Producer             sarama.AsyncProducer
	FiMessageBroadcaster *FiMessageBroadcaster
	GetTime              func() time.Time
}

func NewState(serverConfig infra.Config, kafkaConfig *sarama.Config) *State {
	return &State{
		S3Client:             infra.NewS3Client(serverConfig, infra.NewS3SDK(serverConfig)),
		Producer:             infra.NewKafkaProducer(serverConfig.KafkaBrokers, kafkaConfig),
		FiMessageBroadcaster: &FiMessageBroadcaster{},
		GetTime:              time.Now,
	}
}

func (state *State) Close() {
	state.Producer.Close()
}

type Context struct {
	context.Context
	*State
}

package svc

import (
	"context"
	"time"
	"yodleeops/infra"

	"github.com/IBM/sarama"
)

type State struct {
	S3Client             infra.S3Client
	KafkaConfig          infra.KafkaConfig
	Producer             sarama.AsyncProducer
	FiMessageBroadcaster *FiMessageBroadcaster
	GetTime              func() time.Time
}

func NewState(config infra.Config, kafkaConfig *sarama.Config) *State {
	return &State{
		S3Client:             infra.NewS3Client(config, infra.NewS3SDK(config)),
		KafkaConfig:          infra.KafkaConfigMap[config.ActiveProfile],
		Producer:             infra.NewKafkaProducer(config.KafkaBrokers, kafkaConfig),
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

func (c Context) With(ctx context.Context) Context {
	return Context{Context: ctx, State: c.State}
}

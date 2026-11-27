package svc

import (
	"context"
	"yodleeops/infra"

	"github.com/IBM/sarama"
)

type State struct {
	S3Client             infra.S3Client
	Producer             sarama.AsyncProducer
	FiMessageBroadcaster *FiMessageBroadcaster
}

func NewState(serverConfig infra.Config, kafkaConfig *sarama.Config) *State {
	return &State{
		S3Client:             infra.NewS3Client(serverConfig, infra.NewS3SDK(serverConfig)),
		Producer:             infra.NewKafkaProducer(serverConfig.KafkaBrokers, kafkaConfig),
		FiMessageBroadcaster: &FiMessageBroadcaster{},
	}
}

func (state *State) Close() {
	state.Producer.Close()
}

type Context struct {
	context.Context
	*State
}

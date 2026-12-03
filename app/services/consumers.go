package svc

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"strings"
	"yodleeops/external/yodlee"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
)

type ConsumerConfig[Value any] struct {
	State   *State
	GroupID string
	Topic   infra.Topic
	Handler func(Context, string, Value)
}

type Consumer interface {
	sarama.ConsumerGroupHandler
	Topic() infra.Topic
	GroupID() string
}

func MakeConsumerList(state *State, config infra.KafkaConfig) []Consumer {
	return []Consumer{
		// fi message topics have a statically computed group id because only one node receives messages
		&ConsumerHandler[[]*yodlee.DataExtractsProviderAccount]{
			topic:   config.CnctRefreshTopic.Name,
			state:   state,
			groupID: config.CnctRefreshTopicGroupID,
			handler: ConsumeCnctRefreshMessage,
		},
		&ConsumerHandler[[]*yodlee.DataExtractsAccount]{
			topic:   config.AcctRefreshTopic.Name,
			state:   state,
			groupID: config.AcctRefreshTopicGroupID,
			handler: ConsumeAcctRefreshMessage,
		},
		&ConsumerHandler[[]*yodlee.DataExtractsHolding]{
			topic:   config.HoldRefreshTopic.Name,
			state:   state,
			groupID: config.HoldRefreshTopicGroupID,
			handler: ConsumeHoldRefreshMessage,
		},
		&ConsumerHandler[[]*yodlee.DataExtractsTransaction]{
			topic:   config.TxnRefreshTopic.Name,
			state:   state,
			groupID: config.TxnRefreshTopicGroupID,
			handler: ConsumeTxnRefreshMessage,
		},
		&ConsumerHandler[yodlee.ProviderAccountResponse]{
			topic:   config.CnctResponseTopic.Name,
			state:   state,
			groupID: config.CnctResponseTopicGroupID,
			handler: ConsumeCnctResponseMessage,
		},
		&ConsumerHandler[yodlee.AccountResponse]{
			topic:   config.AcctResponseTopic.Name,
			state:   state,
			groupID: config.AcctResponseTopicGroupID,
			handler: ConsumeAcctResponseMessage,
		},
		&ConsumerHandler[yodlee.HoldingResponse]{
			topic:   config.HoldResponseTopic.Name,
			state:   state,
			groupID: config.HoldResponseTopicGroupID,
			handler: ConsumeHoldResponseMessage,
		},
		&ConsumerHandler[yodlee.TransactionResponse]{
			topic:   config.TxnResponseTopic.Name,
			state:   state,
			groupID: config.TxnResponseTopicGroupID,
			handler: ConsumeTxnResponseMessage,
		},
		&ConsumerHandler[[]DeleteRetry]{
			topic:   config.DeleteRetryTopic.Name,
			state:   state,
			groupID: config.DeleteRetryTopicGroupID,
			handler: ConsumeDeleteRetryMessage,
		},
		// the broadcast topic has a dynamically computed group id because each node receives the message
		&ConsumerHandler[BroadcastOutput]{
			topic:   config.BroadcastTopic.Name,
			state:   state,
			groupID: uuid.NewString(),
			handler: ConsumeBroadcastMessage,
		},
	}
}

func StartConsumers(ctx context.Context, kafkaBrokers []string, saramaConfig *sarama.Config, consumerConfig infra.KafkaConfig, state *State) {
	consumers := MakeConsumerList(state, consumerConfig)

	for _, consumer := range consumers {
		go consumerLoop(ctx, kafkaBrokers, saramaConfig, consumer)
	}

	var sb strings.Builder
	for i, c := range consumers {
		sb.WriteString(fmt.Sprintf("%+v", c))
		if i != len(consumers)-1 {
			sb.WriteRune(' ')
		}
	}
	slog.Info("starting: started consumers", "consumers", sb.String())
}

func consumerLoop(ctx context.Context, kafkaBrokers []string, config *sarama.Config, consumer Consumer) {
	consumerGroup, err := sarama.NewConsumerGroup(kafkaBrokers, consumer.GroupID(), config)
	if err != nil {
		log.Fatalf("failed to create consumer group: %v", err)
	}
	defer consumerGroup.Close()

	topics := []string{consumer.Topic()}
	for {
		if err := consumerGroup.Consume(ctx, topics, consumer); err != nil {
			slog.ErrorContext(ctx, "Consumer: failed to start consumer group", "consumer", fmt.Sprintf("%+v", consumer), "err", err)
		}
		// stop consumer loop when context is canceled.
		if ctx.Err() != nil {
			slog.Info("finished consumer loop", "consumer", fmt.Sprintf("%+v", consumer), "error", ctx.Err())
			return
		}
	}
}

func ConsumeRefreshMessage[Data YodleeInput](
	ctx Context,
	originTopic infra.Topic,
	key string,
	payload []*Data,
	ingest func(ctx Context, profileId string, data []*Data) RefreshResult[OpsFiWrapper[Data]],
) {
	slog.InfoContext(ctx, "Consumer: handling refresh messages", "topic", originTopic, "payload", payload)

	result := ingest(ctx, key, payload)
	slog.InfoContext(ctx, "Consumer: completed refresh ingestion", "topic", originTopic,
		"putResults", fmt.Sprintf("%+v", result.PutResults), "deleteErrs", result.DeleteErrors)

	ProducePutResults(ctx, originTopic, key, result.PutResults, nil)
	ProduceDeleteErrors(ctx, key, result.DeleteErrors)
}

func ConsumeCnctRefreshMessage(ctx Context, key string, cncts []*yodlee.DataExtractsProviderAccount) {
	ConsumeRefreshMessage(ctx, ctx.KafkaConfig.CnctRefreshTopic.Name, key, cncts, IngestCnctRefreshes)
}

func ConsumeAcctRefreshMessage(ctx Context, key string, accts []*yodlee.DataExtractsAccount) {
	ConsumeRefreshMessage(ctx, ctx.KafkaConfig.AcctRefreshTopic.Name, key, accts, IngestAcctsRefreshes)
}

func ConsumeTxnRefreshMessage(ctx Context, key string, txns []*yodlee.DataExtractsTransaction) {
	ConsumeRefreshMessage(ctx, ctx.KafkaConfig.TxnRefreshTopic.Name, key, txns, IngestTxnRefreshes)
}

func ConsumeHoldRefreshMessage(ctx Context, key string, holds []*yodlee.DataExtractsHolding) {
	ConsumeRefreshMessage(ctx, ctx.KafkaConfig.HoldRefreshTopic.Name, key, holds, IngestHoldRefreshes)
}

func ConsumeResponseMessage[Payload any, Data YodleeInput](
	ctx Context,
	originTopic infra.Topic,
	key string,
	payload *Payload,
	ingest func(ctx Context, profileId string, data *Payload) []PutResult[OpsFiWrapper[Data]],
	mapInputs func([]*Data) any,
) {
	slog.InfoContext(ctx, "Consumer: handling response message", "topic", originTopic, "payload", payload)

	putResults := ingest(ctx, key, payload)
	slog.InfoContext(ctx, "Consumer: completed response ingestion",
		"topic", originTopic, "payload", payload, "putResults", fmt.Sprintf("%+v", putResults))

	ProducePutResults(ctx, originTopic, key, putResults, mapInputs)
}

func ConsumeCnctResponseMessage(ctx Context, key string, response yodlee.ProviderAccountResponse) {
	ConsumeResponseMessage(ctx, ctx.KafkaConfig.CnctResponseTopic.Name, key, &response, IngestCnctResponses, wrapProviderAccounts)
}

func ConsumeAcctResponseMessage(ctx Context, key string, response yodlee.AccountResponse) {
	ConsumeResponseMessage(ctx, ctx.KafkaConfig.AcctResponseTopic.Name, key, &response, IngestAcctResponses, wrapAccounts)
}

func ConsumeTxnResponseMessage(ctx Context, key string, response yodlee.TransactionResponse) {
	ConsumeResponseMessage(ctx, ctx.KafkaConfig.TxnResponseTopic.Name, key, &response, IngestTxnResponses, wrapTransactions)
}

func ConsumeHoldResponseMessage(ctx Context, key string, response yodlee.HoldingResponse) {
	ConsumeResponseMessage(ctx, ctx.KafkaConfig.HoldResponseTopic.Name, key, &response, IngestHoldResponses, wrapHoldings)
}

func ConsumeDeleteRetryMessage(ctx Context, key string, deleteRetries []DeleteRetry) {
	slog.InfoContext(ctx, "Consumer: handling delete recovery messages", "deleteRetries", deleteRetries)

	deleteErrors := IngestDeleteRetries(ctx, deleteRetries)
	ProduceDeleteErrors(ctx, key, deleteErrors)
}

type BroadcastOutput struct {
	OriginTopic string            `json:"originTopic"`
	FiMessages  []json.RawMessage `json:"messages"`
}

func ConsumeBroadcastMessage(ctx Context, _ string, broadcast BroadcastOutput) {
	for _, binaryMsg := range broadcast.FiMessages {
		var opsFiMessage OpsFiMessage
		if err := json.Unmarshal(binaryMsg, &opsFiMessage); err != nil {
			slog.ErrorContext(ctx, "Consumer: failed to unmarshal broadcast message opsFiMessage", "err", err)
			continue
		}

		strMsg := string(binaryMsg)
		slog.InfoContext(ctx, "Consumer: broadcasting message", "Topic", opsFiMessage.OriginTopic, "message", strMsg)
		ctx.FiMessageBroadcaster.Broadcast(opsFiMessage.ProfileID, opsFiMessage.OriginTopic, strMsg)
	}
}

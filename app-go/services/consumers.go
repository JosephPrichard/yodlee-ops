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

func MakeConsumerList(state *State, config *infra.ConsumerConfig) []Consumer {
	if config == nil {
		config = &infra.DefaultConsumerConfig
	}
	return []Consumer{
		// fi message topics have a statically computed group id because only one node receives messages
		&ConsumerHandler[[]*yodlee.DataExtractsProviderAccount]{
			topic:   infra.CnctRefreshTopic,
			state:   state,
			groupID: config.CnctRefreshTopicGroupID,
			handler: ConsumeCnctRefreshMessage,
		},
		&ConsumerHandler[[]*yodlee.DataExtractsAccount]{
			topic:   infra.AcctRefreshTopic,
			state:   state,
			groupID: config.AcctRefreshTopicGroupID,
			handler: ConsumeAcctRefreshMessage,
		},
		&ConsumerHandler[[]*yodlee.DataExtractsHolding]{
			topic:   infra.HoldRefreshTopic,
			state:   state,
			groupID: config.HoldRefreshTopicGroupID,
			handler: ConsumeHoldRefreshMessage,
		},
		&ConsumerHandler[[]*yodlee.DataExtractsTransaction]{
			topic:   infra.TxnRefreshTopic,
			state:   state,
			groupID: config.TxnRefreshTopicGroupID,
			handler: ConsumeTxnRefreshMessage,
		},
		&ConsumerHandler[yodlee.ProviderAccountResponse]{
			topic:   infra.CnctResponseTopic,
			state:   state,
			groupID: config.CnctResponseTopicGroupID,
			handler: ConsumeCnctResponseMessage,
		},
		&ConsumerHandler[yodlee.AccountResponse]{
			topic:   infra.AcctResponseTopic,
			state:   state,
			groupID: config.AcctResponseTopicGroupID,
			handler: ConsumeAcctResponseMessage,
		},
		&ConsumerHandler[yodlee.HoldingResponse]{
			topic:   infra.HoldResponseTopic,
			state:   state,
			groupID: config.HoldResponseTopicGroupID,
			handler: ConsumeHoldResponseMessage,
		},
		&ConsumerHandler[yodlee.TransactionResponse]{
			topic:   infra.TxnResponseTopic,
			state:   state,
			groupID: config.TxnResponseTopicGroupID,
			handler: ConsumeTxnResponseMessage,
		},
		&ConsumerHandler[[]DeleteRetry]{
			topic:   infra.DeleteRetryTopic,
			state:   state,
			groupID: config.DeleteRetryTopicGroupID,
			handler: ConsumeDeleteRetryMessage,
		},
		// the broadcast topic has a dynamically computed group id because each node receives the message
		&ConsumerHandler[BroadcastOutput]{
			topic:   infra.BroadcastTopic,
			state:   state,
			groupID: uuid.NewString(),
			handler: ConsumeBroadcastMessage,
		},
	}
}

func StartConsumers(ctx context.Context, kafkaBrokers []string, kafkaConfig *sarama.Config, consumerConfig *infra.ConsumerConfig, state *State) {
	consumers := MakeConsumerList(state, consumerConfig)

	for _, consumer := range consumers {
		go consumerLoop(ctx, kafkaBrokers, kafkaConfig, consumer)
	}

	var sb strings.Builder
	for i, c := range consumers {
		sb.WriteString(fmt.Sprintf("%+v", c))
		if i != len(consumers)-1 {
			sb.WriteRune(' ')
		}
	}
	slog.Info("starting yodlee ops: started consumers", "consumers", sb.String())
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
			slog.ErrorContext(ctx, "failed to start consumer group", "consumer", fmt.Sprintf("%+v", consumer), "err", err)
		}
		// stop consumer loop when context is canceled.
		if ctx.Err() != nil {
			slog.Info("finished consumer loop", "consumer", fmt.Sprintf("%+v", consumer))
			return
		}
	}
}

func ConsumeCnctRefreshMessage(ctx Context, key string, cncts []*yodlee.DataExtractsProviderAccount) {
	slog.InfoContext(ctx, "handling cnct refresh messages", "cncts", cncts)

	result := IngestCnctRefreshes(ctx, key, cncts)
	slog.InfoContext(ctx, "completed cnct refresh ingestion", "putResults", result.PutResults, "deleteErrs", result.DeleteErrors)

	ProducePutResults(ctx, infra.CnctRefreshTopic, key, result.PutResults, nil)
	ProduceDeleteErrors(ctx, key, result.DeleteErrors)
}

func ConsumeAcctRefreshMessage(ctx Context, key string, accts []*yodlee.DataExtractsAccount) {
	slog.InfoContext(ctx, "handling acct refresh messages", "accts", accts)

	result := IngestAcctsRefreshes(ctx, key, accts)
	slog.InfoContext(ctx, "completed acct refresh ingestion", "putResults", result.PutResults, "deleteErrs", result.DeleteErrors)

	ProducePutResults(ctx, infra.AcctRefreshTopic, key, result.PutResults, nil)
	ProduceDeleteErrors(ctx, key, result.DeleteErrors)
}

func ConsumeTxnRefreshMessage(ctx Context, key string, txns []*yodlee.DataExtractsTransaction) {
	slog.InfoContext(ctx, "handling txn refresh messages", "txns", txns)

	result := IngestTxnRefreshes(ctx, key, txns)
	slog.InfoContext(ctx, "completed txn refresh ingestion", "putResults", result.PutResults, "deleteErrs", result.DeleteErrors)

	ProducePutResults(ctx, infra.TxnRefreshTopic, key, result.PutResults, nil)
	ProduceDeleteErrors(ctx, key, result.DeleteErrors)
}

func ConsumeHoldRefreshMessage(ctx Context, key string, holds []*yodlee.DataExtractsHolding) {
	slog.InfoContext(ctx, "handling hold refresh messages", "holds", holds)

	result := IngestHoldRefreshes(ctx, key, holds)
	slog.InfoContext(ctx, "completed hold refresh ingestion", "putResults", result.PutResults, "deleteErrs", result.DeleteErrors)

	ProducePutResults(ctx, infra.HoldRefreshTopic, key, result.PutResults, nil)
	ProduceDeleteErrors(ctx, key, result.DeleteErrors)
}

func ConsumeCnctResponseMessage(ctx Context, key string, cncts yodlee.ProviderAccountResponse) {
	slog.InfoContext(ctx, "handling cnct response messages", "cncts", cncts)

	putResults := IngestCnctResponses(ctx, key, &cncts)

	ProducePutResults(ctx, infra.CnctResponseTopic, key, putResults, func(errInputs []*yodlee.ProviderAccount) any {
		return yodlee.ProviderAccountResponse{ProviderAccount: errInputs}
	})
}

func ConsumeAcctResponseMessage(ctx Context, key string, accts yodlee.AccountResponse) {
	slog.InfoContext(ctx, "handling acct response messages", "accts", accts)

	putResults := IngestAcctResponses(ctx, key, &accts)

	ProducePutResults(ctx, infra.AcctResponseTopic, key, putResults, func(errInputs []*yodlee.Account) any {
		return yodlee.AccountResponse{Account: errInputs}
	})
}

func ConsumeTxnResponseMessage(ctx Context, key string, txns yodlee.TransactionResponse) {
	slog.InfoContext(ctx, "handling txn response messages", "txns", txns)

	putResults := IngestTxnResponses(ctx, key, &txns)

	ProducePutResults(ctx, infra.TxnResponseTopic, key, putResults, func(errInputs []*yodlee.TransactionWithDateTime) any {
		return yodlee.TransactionResponse{Transaction: errInputs}
	})
}

func ConsumeHoldResponseMessage(ctx Context, key string, holds yodlee.HoldingResponse) {
	slog.InfoContext(ctx, "handling hold response messages", "holds", holds)

	putResults := IngestHoldResponses(ctx, key, &holds)

	ProducePutResults(ctx, infra.HoldResponseTopic, key, putResults, func(errInputs []*yodlee.Holding) any {
		return yodlee.HoldingResponse{Holding: errInputs}
	})
}

func ConsumeDeleteRetryMessage(ctx Context, key string, deleteRetries []DeleteRetry) {
	slog.InfoContext(ctx, "handling delete recovery messages", "deleteRetries", deleteRetries)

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
			slog.ErrorContext(ctx, "failed to unmarshal broadcast message opsFiMessage", "err", err)
			continue
		}

		strMsg := string(binaryMsg)
		slog.InfoContext(ctx, "broadcasting message", "Topic", opsFiMessage.OriginTopic, "message", strMsg)
		ctx.FiMessageBroadcaster.Broadcast(opsFiMessage.ProfileID, opsFiMessage.OriginTopic, strMsg)
	}
}

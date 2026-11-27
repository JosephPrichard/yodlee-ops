package svc

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"

	"yodleeops/yodlee"
)

func decodeProduceMsg[JSON any](msg *sarama.ProducerMessage) any {
	v, err := msg.Value.Encode()
	if err != nil {
		return err.Error()
	}
	var value JSON
	if err := json.Unmarshal(v, &value); err != nil {
		return err.Error()
	}
	return value
}

func decodeBroadcast(msg *sarama.ProducerMessage) any {
	v, err := msg.Value.Encode()
	if err != nil {
		return err.Error()
	}
	var broadcast struct {
		OriginTopic infra.Topic `json:"originTopic"`
	}
	if err := json.Unmarshal(v, &broadcast); err != nil {
		return fmt.Errorf("unmarshal broadcast message: %w", err)
	}

	switch broadcast.OriginTopic {
	case infra.CnctResponseTopic:
		return decodeProduceMsg[BroadcastInput[OpsProviderAccount, yodlee.ProviderAccount]](msg)
	case infra.AcctResponseTopic:
		return decodeProduceMsg[BroadcastInput[OpsAccount, yodlee.Account]](msg)
	case infra.HoldResponseTopic:
		return decodeProduceMsg[BroadcastInput[OpsHolding, yodlee.Holding]](msg)
	case infra.TxnResponseTopic:
		return decodeProduceMsg[BroadcastInput[OpsTransaction, yodlee.TransactionWithDateTime]](msg)
	case infra.CnctRefreshTopic:
		return decodeProduceMsg[BroadcastInput[OpsProviderAccountRefresh, yodlee.DataExtractsProviderAccount]](msg)
	case infra.AcctRefreshTopic:
		return decodeProduceMsg[BroadcastInput[OpsAccountRefresh, yodlee.DataExtractsAccount]](msg)
	case infra.HoldRefreshTopic:
		return decodeProduceMsg[BroadcastInput[OpsHoldingRefresh, yodlee.DataExtractsHolding]](msg)
	case infra.TxnRefreshTopic:
		return decodeProduceMsg[BroadcastInput[OpsTransactionRefresh, yodlee.DataExtractsTransaction]](msg)
	default:
		return fmt.Sprintf("decode producer message: unexpected broadcast origin topic: %s", msg.Topic)
	}
}

func decodeProducerMessage(msg *sarama.ProducerMessage) any {
	switch infra.Topic(msg.Topic) {
	case infra.CnctResponseTopic:
		return decodeProduceMsg[yodlee.ProviderAccountResponse](msg)
	case infra.AcctResponseTopic:
		return decodeProduceMsg[yodlee.AccountResponse](msg)
	case infra.HoldResponseTopic:
		return decodeProduceMsg[yodlee.HoldingResponse](msg)
	case infra.TxnResponseTopic:
		return decodeProduceMsg[yodlee.TransactionResponse](msg)
	case infra.CnctRefreshTopic:
		return decodeProduceMsg[[]yodlee.DataExtractsProviderAccount](msg)
	case infra.AcctRefreshTopic:
		return decodeProduceMsg[[]yodlee.DataExtractsAccount](msg)
	case infra.HoldRefreshTopic:
		return decodeProduceMsg[[]yodlee.DataExtractsHolding](msg)
	case infra.TxnRefreshTopic:
		return decodeProduceMsg[[]yodlee.DataExtractsTransaction](msg)
	case infra.DeleteRetryTopic:
		return decodeProduceMsg[DeleteResult](msg)
	case infra.BroadcastTopic:
		return decodeBroadcast(msg)
	default:
		return fmt.Sprintf("decode producer message: unexpected topic: %s", msg.Topic)
	}
}

func ConsumeMockMessages(t *testing.T, mp *saramaMocks.AsyncProducer, count int) []any {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second*5)
	defer cancel()

	t.Logf("consuming mock producer messages: %v", count)

	var messages []any

	for range count {
		select {
		case m := <-mp.Successes():
			messages = append(messages, decodeProducerMessage(m))
		case <-ctx.Done():
			t.Fatalf("timed out while consuming mock producer messages: %v", ctx.Err())
		}
	}

	return messages
}

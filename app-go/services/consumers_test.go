package svc

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"yodleeops/infra"

	"yodleeops/infra/fakes"
	"yodleeops/testutil"
	"yodleeops/yodlee"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type consumersTestContext struct {
	state         *State
	itestProducer sarama.SyncProducer
	mockProducer  *saramaMocks.AsyncProducer
}

func (s *consumersTestContext) Close() {
	s.state.Close()
	s.itestProducer.Close()
}

// setupConsumersTest sets up a modular (INTEGRATION) test for the consumer
func setupConsumersTest(t *testing.T) consumersTestContext {
	kafkaConfig := testutil.NewVirtualKafkaConfig(t)            // Virtualized Kafka
	consumerConfig := testutil.NewVirtualKafkaConsumerConfig(t) // Virtualized Consumer
	mockProducer := testutil.NewMockKafkaProducer(t)            // Mocked Kafka Producer
	s3Client := testutil.NewVirtualS3Client(t)                  // Virtualized S3

	state := &State{S3Client: s3Client, FiMessageBroadcaster: &FiMessageBroadcaster{}, Producer: mockProducer}

	StartConsumers(t.Context(), testutil.KafkaContBrokers, kafkaConfig, &consumerConfig, state)

	itestProducer, err := sarama.NewSyncProducer(testutil.KafkaContBrokers, nil)
	if err != nil {
		t.Fatalf("failed to create kafka producer: %v", err)
	}

	testutil.WaitConsumerGroupsStart(t, consumerConfig.Groups(), kafkaConfig)

	return consumersTestContext{state: state, itestProducer: itestProducer, mockProducer: mockProducer}
}

var (
	ProviderAccountRefresh = yodlee.DataExtractsProviderAccount{
		Id:          99,
		LastUpdated: "2025-06-13",
		RequestId:   "REQUEST",
	}

	AccountRefresh = yodlee.DataExtractsAccount{
		ProviderAccountId: 99,
		Id:                999,
		LastUpdated:       "2025-06-13",
		AccountName:       "Savings Data",
	}

	HoldingRefresh = yodlee.DataExtractsHolding{
		AccountId:   999,
		Id:          9999,
		LastUpdated: "2025-06-13",
		HoldingType: "Stock",
	}

	TransactionRefresh = yodlee.DataExtractsTransaction{
		AccountId:   999,
		Id:          9999,
		Date:        "2025-06-13T07:06:18Z",
		CheckNumber: "1299",
	}

	ProviderAccountResponse = yodlee.ProviderAccount{
		Id:          77,
		LastUpdated: "2025-06-13",
		RequestId:   "REQUEST",
	}

	AccountResponse = yodlee.Account{
		ProviderAccountId: 77,
		Id:                777,
		LastUpdated:       "2025-06-13",
		AccountName:       "Savings Data",
	}

	HoldingResponse = yodlee.Holding{
		AccountId:   777,
		Id:          7777,
		LastUpdated: "2025-06-13",
		HoldingType: "Stock",
	}

	TransactionResponse = yodlee.TransactionWithDateTime{
		AccountId:   777,
		Id:          7777,
		Date:        "2025-06-13T07:06:18Z",
		CheckNumber: "1299",
	}
)

func wantBroadcastMsgs() []any {
	m := []any{
		BroadcastInput[OpsProviderAccountRefresh, yodlee.DataExtractsProviderAccount]{
			OriginTopic: infra.CnctRefreshTopic,
			FiMessages: []OpsProviderAccountRefresh{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.CnctRefreshTopic},
					Data:         ProviderAccountRefresh,
				},
			},
		},
		BroadcastInput[OpsAccountRefresh, yodlee.DataExtractsAccount]{
			OriginTopic: infra.AcctRefreshTopic,
			FiMessages: []OpsAccountRefresh{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.AcctRefreshTopic},
					Data:         AccountRefresh,
				},
			},
		},
		BroadcastInput[OpsHoldingRefresh, yodlee.DataExtractsHolding]{
			OriginTopic: infra.HoldRefreshTopic,
			FiMessages: []OpsHoldingRefresh{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.HoldRefreshTopic},
					Data:         HoldingRefresh,
				},
			},
		},
		BroadcastInput[OpsTransactionRefresh, yodlee.DataExtractsTransaction]{
			OriginTopic: infra.TxnRefreshTopic,
			FiMessages: []OpsTransactionRefresh{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.TxnRefreshTopic},
					Data:         TransactionRefresh,
				},
			},
		},
		BroadcastInput[OpsProviderAccount, yodlee.ProviderAccount]{
			OriginTopic: infra.CnctResponseTopic,
			FiMessages: []OpsProviderAccount{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.CnctResponseTopic},
					Data:         ProviderAccountResponse,
				},
			},
		},
		BroadcastInput[OpsAccount, yodlee.Account]{
			OriginTopic: infra.AcctResponseTopic,
			FiMessages: []OpsAccount{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.AcctResponseTopic},
					Data:         AccountResponse,
				},
			},
		},
		BroadcastInput[OpsHolding, yodlee.Holding]{
			OriginTopic: infra.HoldResponseTopic,
			FiMessages: []OpsHolding{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.HoldResponseTopic},
					Data:         HoldingResponse,
				},
			},
		},
		BroadcastInput[OpsTransaction, yodlee.TransactionWithDateTime]{
			OriginTopic: infra.TxnResponseTopic,
			FiMessages: []OpsTransaction{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.TxnResponseTopic},
					Data:         TransactionResponse,
				},
			},
		},
	}
	// deterministic sort order (based on typename)
	slices.SortFunc(m, func(a, b any) int {
		return strings.Compare(fmt.Sprintf("%T", a), fmt.Sprintf("%T", b))
	})
	return m
}

func wantIngestedKeys(aws infra.S3Client) []testutil.WantKey {
	return []testutil.WantKey{
		{Bucket: aws.CnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: aws.CnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: aws.CnctBucket, Key: "p1/1/20/2025-06-14"},
		//{Bucket: infra.CnctBucket, Key: "p1/1/30/2025-06-15"},
		{Bucket: aws.CnctBucket, Key: "p1/1/99/2025-06-13"},
		{Bucket: aws.CnctBucket, Key: "p1/1/77/2025-06-13"},

		// AcctBucket
		{Bucket: aws.AcctBucket, Key: "p1/1/10/100/2025-06-12"},
		{Bucket: aws.AcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: aws.AcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: aws.AcctBucket, Key: "p2/1/30/400/2025-06-15"},
		{Bucket: aws.AcctBucket, Key: "p1/1/99/999/2025-06-13"},
		{Bucket: aws.AcctBucket, Key: "p1/1/77/777/2025-06-13"},

		// HoldBucket
		{Bucket: aws.HoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		{Bucket: aws.HoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: aws.HoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: aws.HoldBucket, Key: "p2/1/200/2000/2025-06-15"},
		{Bucket: aws.HoldBucket, Key: "p1/1/999/9999/2025-06-13"},
		{Bucket: aws.HoldBucket, Key: "p1/1/777/7777/2025-06-13"},

		// TxnBucket
		//{Bucket: aws.TxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		//{Bucket: aws.TxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: aws.TxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: aws.TxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: aws.TxnBucket, Key: "p1/1/999/9999/2025-06-13T07:06:18Z"},
		{Bucket: aws.TxnBucket, Key: "p1/1/777/7777/2025-06-13T07:06:18Z"},
	}
}

func TestConsumers(t *testing.T) {
	c := setupConsumersTest(t)
	defer c.Close()

	state := c.state

	key := "p1" // all messages for same profileId.

	tests := []struct {
		topic infra.Topic
		value any
	}{
		// Refreshes
		{
			topic: infra.CnctRefreshTopic,
			value: []yodlee.DataExtractsProviderAccount{ProviderAccountRefresh},
		},
		{
			topic: infra.AcctRefreshTopic,
			value: []yodlee.DataExtractsAccount{AccountRefresh},
		},
		{
			topic: infra.HoldRefreshTopic,
			value: []yodlee.DataExtractsHolding{HoldingRefresh},
		},
		{
			topic: infra.TxnRefreshTopic,
			value: []yodlee.DataExtractsTransaction{TransactionRefresh},
		},
		// Responses
		{
			topic: infra.CnctResponseTopic,
			value: yodlee.ProviderAccountResponse{ProviderAccount: []yodlee.ProviderAccount{ProviderAccountResponse}},
		},
		{
			topic: infra.AcctResponseTopic,
			value: yodlee.AccountResponse{Account: []yodlee.Account{AccountResponse}},
		},
		{
			topic: infra.HoldResponseTopic,
			value: yodlee.HoldingResponse{Holding: []yodlee.Holding{HoldingResponse}},
		},
		{
			topic: infra.TxnResponseTopic,
			value: yodlee.TransactionResponse{Transaction: []yodlee.TransactionWithDateTime{TransactionResponse}},
		},
		{
			topic: infra.DeleteRetryTopic,
			value: []DeleteRetry{
				{
					Kind:   ListKind,
					Bucket: state.S3Client.TxnBucket,
					Prefix: "p1/1/100/3000",
				},
				{
					Kind:   DeleteKind,
					Bucket: state.S3Client.CnctBucket,
					Keys:   []string{"p1/1/30/2025-06-15"},
				},
			},
		},
	}

	for _, test := range tests {
		// expect one message to be produced per `PutResult` except DeleteRetries
		if _, ok := test.value.([]DeleteRetry); !ok {
			c.mockProducer.ExpectInputAndSucceed()
		}

		// produce a message to be consumed by SUT
		v, err := json.Marshal(test.value)
		require.NoError(t, err)
		err = c.itestProducer.SendMessages([]*sarama.ProducerMessage{
			{
				Topic: string(test.topic),
				Key:   sarama.ByteEncoder(key),
				Value: sarama.ByteEncoder(v),
			},
		})
		require.NoError(t, err)
	}

	wantBroadcastMessages := wantBroadcastMsgs()

	broadcastMessages := AwaitMockProducer(t, c.mockProducer, len(wantBroadcastMessages))

	// deterministic sort order (based on typename)
	slices.SortFunc(broadcastMessages, func(a, b any) int {
		return strings.Compare(fmt.Sprintf("%T", a), fmt.Sprintf("%T", b))
	})

	testutil.Equal(t, wantBroadcastMessages, broadcastMessages, cmpopts.IgnoreFields(OpsFiMessage{}, "Timestamp"))

	// removed keys are commented.
	assert.ElementsMatch(t, wantIngestedKeys(state.S3Client), testutil.GetAllKeys(t, state.S3Client))
}

var (
	ProviderAccountRefreshSlice = []yodlee.DataExtractsProviderAccount{ProviderAccountRefresh}
	AccountRefreshSlice         = []yodlee.DataExtractsAccount{AccountRefresh}
	HoldingRefreshSlice         = []yodlee.DataExtractsHolding{HoldingRefresh}
	TransactionRefreshSlice     = []yodlee.DataExtractsTransaction{TransactionRefresh}

	ProviderAccountResponseSlice = yodlee.ProviderAccountResponse{ProviderAccount: []yodlee.ProviderAccount{ProviderAccountResponse}}
	AccountResponseSlice         = yodlee.AccountResponse{Account: []yodlee.Account{AccountResponse}}
	HoldingResponseSlice         = yodlee.HoldingResponse{Holding: []yodlee.Holding{HoldingResponse}}
	TransactionResponseSlice     = yodlee.TransactionResponse{Transaction: []yodlee.TransactionWithDateTime{TransactionResponse}}
)

var WantPutRetryMessages = []any{
	ProviderAccountResponseSlice,
	AccountResponseSlice,
	HoldingResponseSlice,
	TransactionResponseSlice,
	ProviderAccountRefreshSlice,
	AccountRefreshSlice,
	HoldingRefreshSlice,
	TransactionRefreshSlice,
}

func TestConsumers_S3Errors(t *testing.T) {
	c := setupConsumersTest(t)
	defer c.Close()

	state := c.state

	key := "p1" // all messages for same profileId.

	tests := []struct {
		topic      infra.Topic
		failPutKey string
		value      any
	}{
		// Refreshes
		{
			topic:      infra.CnctRefreshTopic,
			failPutKey: "p1/1/99/2025-06-13",
			value:      ProviderAccountRefreshSlice,
		},
		{
			topic:      infra.AcctRefreshTopic,
			failPutKey: "p1/1/99/999/2025-06-13",
			value:      AccountRefreshSlice,
		},
		{
			topic:      infra.HoldRefreshTopic,
			failPutKey: "p1/1/999/9999/2025-06-13",
			value:      HoldingRefreshSlice,
		},
		{
			topic:      infra.TxnRefreshTopic,
			failPutKey: "p1/1/999/9999/2025-06-13T07:06:18Z",
			value:      TransactionRefreshSlice,
		},
		// Responses
		{
			topic:      infra.CnctResponseTopic,
			failPutKey: "p1/1/77/2025-06-13",
			value:      ProviderAccountResponseSlice,
		},
		{
			topic:      infra.AcctResponseTopic,
			failPutKey: "p1/1/77/777/2025-06-13",
			value:      AccountResponseSlice,
		},
		{
			topic:      infra.HoldResponseTopic,
			failPutKey: "p1/1/777/7777/2025-06-13",
			value:      HoldingResponseSlice,
		},
		{
			topic:      infra.TxnResponseTopic,
			failPutKey: "p1/1/777/7777/2025-06-13T07:06:18Z",
			value:      TransactionResponseSlice,
		},
	}

	for _, test := range tests {
		fakes.SetBadS3Client(&state.S3Client, fakes.BadS3Config{
			FailPutKey: test.failPutKey,
		})

		// expect one message to be produced per `PutResult`
		c.mockProducer.ExpectInputAndSucceed()

		// produce a message to be consumed by SUT
		v, err := json.Marshal(test.value)
		require.NoError(t, err)
		err = c.itestProducer.SendMessages([]*sarama.ProducerMessage{
			{
				Topic: string(test.topic),
				Key:   sarama.ByteEncoder(key),
				Value: sarama.ByteEncoder(v),
			},
		})
		require.NoError(t, err)
	}

	messages := AwaitMockProducer(t, c.mockProducer, len(WantPutRetryMessages))
	assert.ElementsMatch(t, WantPutRetryMessages, messages)
}

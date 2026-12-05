package svc

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
	"yodleeops/external/yodlee"
	"yodleeops/infra"
	"yodleeops/testutil"
	"yodleeops/testutil/fakes"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type consumersTestContext struct {
	kafkaTest    *testutil.KafkaTest
	s3Client     infra.S3Client
	mockProducer *saramaMocks.AsyncProducer
}

func (c *consumersTestContext) Close() {
	c.mockProducer.Close()
	c.kafkaTest.Close()
}

var (
	StaticTimestamp    = time.Now()
	StaticTimestampStr = StaticTimestamp.Format(time.RFC3339Nano)
)

var consumerTestBucketMembers = []testutil.BucketMember{
	// CnctBucket
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},

	// AcctBucket
	{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-12"},
	{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-13"},
	{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
	{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},

	// HoldBucket
	{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
	{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
	{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
	{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},

	// TxnBucket
	{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
}

// setupConsumersTest sets up a modular (INTEGRATION) test for the consumer
func setupConsumersTest(t *testing.T) consumersTestContext {
	kafkaTest := testutil.NewKafkaTest(t, testutil.TestKafkaConfig.Topics()) // Virtualized Kafka

	mockProducer := saramaMocks.NewAsyncProducer(t, testutil.TestSaramaConfig) // Mock Kafka Producer
	s3Client := testutil.NewVirtualS3Client(t, consumerTestBucketMembers)      // Virtualized S3

	return consumersTestContext{kafkaTest: kafkaTest, s3Client: s3Client, mockProducer: mockProducer}
}

func (c *consumersTestContext) TestState(opts ...func(*State)) *State {
	state := &State{
		S3Client:             c.s3Client,
		FiMessageBroadcaster: &FiMessageBroadcaster{},
		KafkaConfig:          testutil.TestKafkaConfig,
		Producer:             c.mockProducer,
		GetTime: func() time.Time {
			return StaticTimestamp
		},
	}
	for _, opt := range opts {
		opt(state)
	}
	return state
}

// asJson returns the map representation of any data structure (convenience)
func asJson(o any) any {
	data, err := json.Marshal(o)
	if err != nil {
		panic(err)
	}
	var result any
	if err = json.Unmarshal(data, &result); err != nil {
		panic(err)
	}
	return result
}

var (
	ProviderAccountRefresh = yodlee.DataExtractsProviderAccount{
		ID:          99,
		LastUpdated: "2025-06-13",
		RequestID:   "REQUEST",
	}

	AccountRefresh = yodlee.DataExtractsAccount{
		ProviderAccountID: 99,
		ID:                999,
		LastUpdated:       "2025-06-13",
		AccountName:       "Savings Data",
	}

	HoldingRefresh = yodlee.DataExtractsHolding{
		AccountID:   999,
		ID:          9999,
		LastUpdated: "2025-06-13",
		HoldingType: "Stock",
	}

	TransactionRefresh = yodlee.DataExtractsTransaction{
		AccountID:   999,
		ID:          9999,
		Date:        "2025-06-13T07:06:18Z",
		CheckNumber: "1299",
	}

	ProviderAccountResponse = yodlee.ProviderAccount{
		ID:          77,
		LastUpdated: "2025-06-13",
		RequestID:   "REQUEST",
	}

	AccountResponse = yodlee.Account{
		ProviderAccountID: 77,
		ID:                777,
		LastUpdated:       "2025-06-13",
		AccountName:       "Savings Data",
	}

	HoldingResponse = yodlee.Holding{
		AccountID:   777,
		ID:          7777,
		LastUpdated: "2025-06-13",
		HoldingType: "Stock",
	}

	TransactionResponse = yodlee.TransactionWithDateTime{
		AccountID:   777,
		ID:          7777,
		Date:        "2025-06-13T07:06:18Z",
		CheckNumber: "1299",
	}
)

var wantBroadcastMsgs = []any{
	map[string]any{
		"originTopic": testutil.CnctRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.CnctRefreshTopic,
				"data":        asJson(ProviderAccountRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.AcctRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.AcctRefreshTopic,
				"data":        asJson(AccountRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.HoldRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.HoldRefreshTopic,
				"data":        asJson(HoldingRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.TxnRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.TxnRefreshTopic,
				"data":        asJson(TransactionRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.CnctResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.CnctResponseTopic,
				"data":        asJson(ProviderAccountResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.AcctResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.AcctResponseTopic,
				"data":        asJson(AccountResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.HoldResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.HoldResponseTopic,
				"data":        asJson(HoldingResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": testutil.TxnResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": testutil.TxnResponseTopic,
				"data":        asJson(TransactionResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
}

func sortByOriginTopic(slice []any) {
	slices.SortFunc(slice, func(a, b any) int {
		return strings.Compare(a.(map[string]any)["originTopic"].(string), b.(map[string]any)["originTopic"].(string))
	})
}

func init() {
	sortByOriginTopic(wantBroadcastMsgs)
}

func wantIngestedKeys(aws infra.S3Client) []testutil.WantKey {
	// removed keys are commented.
	return []testutil.WantKey{
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
		//{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/99/2025-06-13"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/77/2025-06-13"},

		// AcctBucket
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-12"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/99/999/2025-06-13"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/77/777/2025-06-13"},

		// HoldBucket
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/999/9999/2025-06-13"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/777/7777/2025-06-13"},

		// TxnBucket
		//{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		//{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/999/9999/2025-06-13T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/777/7777/2025-06-13T07:06:18Z"},
	}
}

func TestConsumers(t *testing.T) {
	c := setupConsumersTest(t)
	defer c.Close()

	ctx := t.Context()

	StartConsumers(ctx, testutil.KafkaContBrokers, testutil.TestSaramaConfig, testutil.TestKafkaConfig, c.TestState())
	c.kafkaTest.WaitConsumers(testutil.TestKafkaConfig.Groups())

	key := "p1" // all messages for same profileID.

	tests := []struct {
		topic infra.Topic
		value any
	}{
		// Refreshes
		{
			topic: testutil.CnctRefreshTopic,
			value: []yodlee.DataExtractsProviderAccount{ProviderAccountRefresh},
		},
		{
			topic: testutil.AcctRefreshTopic,
			value: []yodlee.DataExtractsAccount{AccountRefresh},
		},
		{
			topic: testutil.HoldRefreshTopic,
			value: []yodlee.DataExtractsHolding{HoldingRefresh},
		},
		{
			topic: testutil.TxnRefreshTopic,
			value: []yodlee.DataExtractsTransaction{TransactionRefresh},
		},
		// Responses
		{
			topic: testutil.CnctResponseTopic,
			value: yodlee.ProviderAccountResponse{ProviderAccount: []*yodlee.ProviderAccount{&ProviderAccountResponse}},
		},
		{
			topic: testutil.AcctResponseTopic,
			value: yodlee.AccountResponse{Account: []*yodlee.Account{&AccountResponse}},
		},
		{
			topic: testutil.HoldResponseTopic,
			value: yodlee.HoldingResponse{Holding: []*yodlee.Holding{&HoldingResponse}},
		},
		{
			topic: testutil.TxnResponseTopic,
			value: yodlee.TransactionResponse{Transaction: []*yodlee.TransactionWithDateTime{&TransactionResponse}},
		},
		{
			topic: testutil.DeleteRetryTopic,
			value: []DeleteRetry{
				{
					Kind:   ListKind,
					Bucket: infra.LocalTxnBucket,
					Prefix: "p1/1/100/3000",
				},
				{
					Kind:   DeleteKind,
					Bucket: infra.LocalCnctBucket,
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
		err = c.kafkaTest.TestProducer.SendMessages([]*sarama.ProducerMessage{
			{
				Topic: test.topic,
				Key:   sarama.ByteEncoder(key),
				Value: sarama.ByteEncoder(v),
			},
		})
		require.NoError(t, err)
	}

	broadcastMessages := testutil.GetKafkaMockMessages(t, c.mockProducer, len(wantBroadcastMsgs))
	sortByOriginTopic(broadcastMessages)
	testutil.Equal(t, wantBroadcastMsgs, broadcastMessages, cmpopts.IgnoreFields(OpsFiMessage{}, "Timestamp"))

	assert.ElementsMatch(t, wantIngestedKeys(c.s3Client), testutil.GetAllKeys(t, c.s3Client))
}

var (
	ProviderAccountRefreshSlice = []yodlee.DataExtractsProviderAccount{ProviderAccountRefresh}
	AccountRefreshSlice         = []yodlee.DataExtractsAccount{AccountRefresh}
	HoldingRefreshSlice         = []yodlee.DataExtractsHolding{HoldingRefresh}
	TransactionRefreshSlice     = []yodlee.DataExtractsTransaction{TransactionRefresh}

	ProviderAccountResponseSlice = yodlee.ProviderAccountResponse{ProviderAccount: []*yodlee.ProviderAccount{&ProviderAccountResponse}}
	AccountResponseSlice         = yodlee.AccountResponse{Account: []*yodlee.Account{&AccountResponse}}
	HoldingResponseSlice         = yodlee.HoldingResponse{Holding: []*yodlee.Holding{&HoldingResponse}}
	TransactionResponseSlice     = yodlee.TransactionResponse{Transaction: []*yodlee.TransactionWithDateTime{&TransactionResponse}}
)

var WantPutRetryMessages = []any{
	asJson(ProviderAccountRefreshSlice),
	asJson(AccountRefreshSlice),
	asJson(HoldingRefreshSlice),
	asJson(TransactionRefreshSlice),
	asJson(ProviderAccountResponseSlice),
	asJson(AccountResponseSlice),
	asJson(HoldingResponseSlice),
	asJson(TransactionResponseSlice),
}

func TestConsumers_S3Errors(t *testing.T) {
	c := setupConsumersTest(t)
	defer c.Close()

	key := "p1" // all messages for same profileID.

	tests := []struct {
		topic      infra.Topic
		failPutKey string
		value      any
	}{
		// Refreshes
		{
			topic:      testutil.CnctRefreshTopic,
			failPutKey: "p1/1/99/2025-06-13",
			value:      ProviderAccountRefreshSlice,
		},
		{
			topic:      testutil.AcctRefreshTopic,
			failPutKey: "p1/1/99/999/2025-06-13",
			value:      AccountRefreshSlice,
		},
		{
			topic:      testutil.HoldRefreshTopic,
			failPutKey: "p1/1/999/9999/2025-06-13",
			value:      HoldingRefreshSlice,
		},
		{
			topic:      testutil.TxnRefreshTopic,
			failPutKey: "p1/1/999/9999/2025-06-13T07:06:18Z",
			value:      TransactionRefreshSlice,
		},
		// Responses
		{
			topic:      testutil.CnctResponseTopic,
			failPutKey: "p1/1/77/2025-06-13",
			value:      ProviderAccountResponseSlice,
		},
		{
			topic:      testutil.AcctResponseTopic,
			failPutKey: "p1/1/77/777/2025-06-13",
			value:      AccountResponseSlice,
		},
		{
			topic:      testutil.HoldResponseTopic,
			failPutKey: "p1/1/777/7777/2025-06-13",
			value:      HoldingResponseSlice,
		},
		{
			topic:      testutil.TxnResponseTopic,
			failPutKey: "p1/1/777/7777/2025-06-13T07:06:18Z",
			value:      TransactionResponseSlice,
		},
	}

	for i, test := range tests {
		t.Run(test.topic, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel() // cancels the active consumer as soon as the test is completed

			state := c.TestState(func(state *State) {
				state.S3Client = fakes.NewBadS3Client(state.S3Client, fakes.BadS3Config{
					FailPutKey: test.failPutKey,
				})
			})

			StartConsumers(ctx, testutil.KafkaContBrokers, testutil.TestSaramaConfig, testutil.TestKafkaConfig, state)
			c.kafkaTest.WaitConsumers(testutil.TestKafkaConfig.Groups())

			// expect one message to be produced per `PutResult`
			c.mockProducer.ExpectInputAndSucceed()

			// produce a message to be consumed by SUT
			v, err := json.Marshal(test.value)
			require.NoError(t, err)
			err = c.kafkaTest.TestProducer.SendMessages([]*sarama.ProducerMessage{
				{
					Topic: test.topic,
					Key:   sarama.ByteEncoder(key),
					Value: sarama.ByteEncoder(v),
				},
			})
			require.NoError(t, err)

			messages := testutil.GetKafkaMockMessages(t, c.mockProducer, 1)
			assert.ElementsMatch(t, []any{WantPutRetryMessages[i]}, messages)
		})
	}
}

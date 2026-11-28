package svc

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
	"yodleeops/external/yodlee"
	"yodleeops/infra"

	"yodleeops/infra/fakes"
	"yodleeops/testutil"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type consumersTestContext struct {
	state        *State
	kafkaTest    *testutil.KafkaTest
	mockProducer *saramaMocks.AsyncProducer
}

func (s *consumersTestContext) Close() {
	s.state.Close()
	s.kafkaTest.Close()
}

var (
	StaticTimestamp    = time.Now()
	StaticTimestampStr = StaticTimestamp.Format(time.RFC3339Nano)
)

// setupConsumersTest sets up a modular (INTEGRATION) test for the consumer
func setupConsumersTest(t *testing.T) consumersTestContext {
	kafkaTest := testutil.NewKafkaTest(t, infra.TopicList) // Virtualized Kafka

	consumerConfig := testutil.NewTestKafkaConsumerConfig(t)                  // Virtualized Kafka Consumer
	mockProducer := saramaMocks.NewAsyncProducer(t, testutil.TestKafkaConfig) // Mock Kafka Producer
	s3Client := testutil.NewVirtualS3Client(t)                                // Virtualized S3

	state := &State{
		S3Client:             s3Client,
		FiMessageBroadcaster: &FiMessageBroadcaster{},
		Producer:             mockProducer,
		GetTime: func() time.Time {
			return StaticTimestamp
		},
	}
	StartConsumers(t.Context(), testutil.KafkaContBrokers, testutil.TestKafkaConfig, &consumerConfig, state)

	kafkaTest.WaitConsumers(consumerConfig.Groups())

	return consumersTestContext{state: state, kafkaTest: kafkaTest, mockProducer: mockProducer}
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
		"originTopic": infra.CnctRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.CnctRefreshTopic,
				"data":        asJson(ProviderAccountRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.AcctRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.AcctRefreshTopic,
				"data":        asJson(AccountRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.HoldRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.HoldRefreshTopic,
				"data":        asJson(HoldingRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.TxnRefreshTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.TxnRefreshTopic,
				"data":        asJson(TransactionRefresh),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.CnctResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.CnctResponseTopic,
				"data":        asJson(ProviderAccountResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.AcctResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.AcctResponseTopic,
				"data":        asJson(AccountResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.HoldResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.HoldResponseTopic,
				"data":        asJson(HoldingResponse),
				"timestamp":   StaticTimestampStr,
			},
		},
	},
	map[string]any{
		"originTopic": infra.TxnResponseTopic,
		"messages": []any{
			map[string]any{
				"profileId":   "p1",
				"originTopic": infra.TxnResponseTopic,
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

	key := "p1" // all messages for same profileID.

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
			value: yodlee.ProviderAccountResponse{ProviderAccount: []*yodlee.ProviderAccount{&ProviderAccountResponse}},
		},
		{
			topic: infra.AcctResponseTopic,
			value: yodlee.AccountResponse{Account: []*yodlee.Account{&AccountResponse}},
		},
		{
			topic: infra.HoldResponseTopic,
			value: yodlee.HoldingResponse{Holding: []*yodlee.Holding{&HoldingResponse}},
		},
		{
			topic: infra.TxnResponseTopic,
			value: yodlee.TransactionResponse{Transaction: []*yodlee.TransactionWithDateTime{&TransactionResponse}},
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

	assert.ElementsMatch(t, wantIngestedKeys(state.S3Client), testutil.GetAllKeys(t, state.S3Client))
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
	asJson(ProviderAccountResponseSlice),
	asJson(AccountResponseSlice),
	asJson(HoldingResponseSlice),
	asJson(TransactionResponseSlice),
	asJson(ProviderAccountRefreshSlice),
	asJson(AccountRefreshSlice),
	asJson(HoldingRefreshSlice),
	asJson(TransactionRefreshSlice),
}

func TestConsumers_S3Errors(t *testing.T) {
	c := setupConsumersTest(t)
	defer c.Close()

	state := c.state

	key := "p1" // all messages for same profileID.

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
		err = c.kafkaTest.TestProducer.SendMessages([]*sarama.ProducerMessage{
			{
				Topic: test.topic,
				Key:   sarama.ByteEncoder(key),
				Value: sarama.ByteEncoder(v),
			},
		})
		require.NoError(t, err)
	}

	messages := testutil.GetKafkaMockMessages(t, c.mockProducer, len(WantPutRetryMessages))
	assert.ElementsMatch(t, WantPutRetryMessages, messages)
}

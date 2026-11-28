package svc

import (
	"errors"
	"testing"
	"time"
	"yodleeops/external/yodlee"
	"yodleeops/testutil"

	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/stretchr/testify/assert"
)

// setupProducerTest sets up a modular (UNIT) test for the producer
func setupProducerTest(t *testing.T) (Context, *saramaMocks.AsyncProducer) {
	mockProducer := testutil.NewMockKafkaProducer(t) // Mocked Kafka Producer

	state := &State{Producer: mockProducer, KafkaConfig: testutil.TestKafkaConfig}
	return Context{Context: t.Context(), State: state}, mockProducer
}

func TestProduceDeleteErrors(t *testing.T) {
	ctx, mockProducer := setupProducerTest(t)
	defer mockProducer.Close()

	deleteErrs := []DeleteResult{
		{
			Bucket: "Bucket",
			Keys:   []string{"key1", "key2"},
			Err:    errors.New("err1"),
		},
		{
			Bucket: "Bucket",
			Prefix: "prefix",
			Err:    errors.New("err1"),
		},
	}

	for range deleteErrs {
		mockProducer.ExpectInputAndSucceed()
	}
	ProduceDeleteErrors(ctx, "p1", deleteErrs)

	wantMessages := []any{
		map[string]any{
			"kind":   "delete",
			"bucket": "Bucket",
			"prefix": "",
			"keys":   []any{"key1", "key2"},
		},
		map[string]any{
			"kind":   "list",
			"bucket": "Bucket",
			"prefix": "prefix",
			"keys":   nil,
		},
	}

	messages := testutil.GetKafkaMockMessages(t, mockProducer, len(wantMessages))
	assert.ElementsMatch(t, wantMessages, messages)
}

func TestProducePutResults(t *testing.T) {
	ctx, mockProducer := setupProducerTest(t)
	defer mockProducer.Close()

	timestamp := time.Now()

	putResults := []PutResult[OpsProviderAccountRefresh]{
		{
			Key: "p1/1/1/2025-06-12",
			Input: OpsProviderAccountRefresh{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctRefreshTopic, Timestamp: timestamp},
				Data: &yodlee.DataExtractsProviderAccount{
					ID:          90,
					LastUpdated: "2025-06-12",
					RequestID:   "REQUEST",
				},
			},
		},
		{
			Err: errors.New("error"),
			Key: "p1/1/1/2025-06-13",
			Input: OpsProviderAccountRefresh{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctRefreshTopic},
				Data: &yodlee.DataExtractsProviderAccount{
					ID:          90,
					LastUpdated: "2025-06-13",
					RequestID:   "REQUEST",
				},
			},
		},
	}

	for range putResults {
		mockProducer.ExpectInputAndSucceed()
	}
	ProducePutResults(ctx, testutil.CnctRefreshTopic, "p1", putResults, nil)

	wantMessages := []any{
		map[string]any{
			"originTopic": testutil.CnctRefreshTopic,
			"messages": []any{
				map[string]any{
					"profileId":   "p1",
					"originTopic": testutil.CnctRefreshTopic,
					"data": map[string]any{
						"id":                       float64(90),
						"lastUpdated":              "2025-06-12",
						"requestId":                "REQUEST",
						"dataset":                  nil,
						"sourceProviderAccountIds": nil,
					},
					"timestamp": timestamp.Format(time.RFC3339Nano),
				},
			},
		},
		[]any{map[string]any{
			"lastUpdated":              "2025-06-13",
			"requestId":                "REQUEST",
			"id":                       float64(90),
			"dataset":                  nil,
			"sourceProviderAccountIds": nil,
		}},
	}

	messages := testutil.GetKafkaMockMessages(t, mockProducer, len(wantMessages))
	testutil.Equal(t, wantMessages, messages)
}

package svc

import (
	"errors"
	"testing"
	"yodleeops/infra"
	"yodleeops/testutil"
	"yodleeops/yodlee"

	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/stretchr/testify/assert"
)

// setupProducerTest sets up a modular (UNIT) test for the producer
func setupProducerTest(t *testing.T) (Context, *saramaMocks.AsyncProducer) {
	mockProducer := testutil.NewMockKafkaProducer(t) // Mocked Kafka Producer

	state := &State{Producer: mockProducer}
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
		DeleteResult{Bucket: "Bucket", Keys: []string{"key1", "key2"}},
		DeleteResult{Bucket: "Bucket", Prefix: "prefix"},
	}

	messages := ConsumeMockMessages(t, mockProducer, len(wantMessages))
	assert.ElementsMatch(t, wantMessages, messages)
}

func TestProducePutResults(t *testing.T) {
	ctx, mockProducer := setupProducerTest(t)
	defer mockProducer.Close()

	putResults := []PutResult[OpsProviderAccountRefresh]{
		{
			Key: "p1/1/1/2025-06-12",
			Input: OpsProviderAccountRefresh{
				OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.CnctRefreshTopic},
				Data: yodlee.DataExtractsProviderAccount{
					Id:          90,
					LastUpdated: "2025-06-12",
					RequestId:   "REQUEST",
				},
			},
		},
		{
			Err: errors.New("error"),
			Key: "p1/1/1/2025-06-13",
			Input: OpsProviderAccountRefresh{
				OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.CnctRefreshTopic},
				Data: yodlee.DataExtractsProviderAccount{
					Id:          90,
					LastUpdated: "2025-06-13",
					RequestId:   "REQUEST",
				},
			},
		},
	}

	for range putResults {
		mockProducer.ExpectInputAndSucceed()
	}
	ProducePutResults(ctx, infra.CnctRefreshTopic, "p1", putResults, nil)

	wantMessages := []any{
		BroadcastInput[OpsProviderAccountRefresh, yodlee.DataExtractsProviderAccount]{
			OriginTopic: infra.CnctRefreshTopic,
			FiMessages: []OpsProviderAccountRefresh{
				{
					OpsFiMessage: OpsFiMessage{ProfileId: "p1", OriginTopic: infra.CnctRefreshTopic},
					Data: yodlee.DataExtractsProviderAccount{
						Id:          90,
						LastUpdated: "2025-06-12",
						RequestId:   "REQUEST",
					},
				},
			},
		},
		[]yodlee.DataExtractsProviderAccount{{LastUpdated: "2025-06-13", RequestId: "REQUEST", Id: 90}},
	}

	messages := ConsumeMockMessages(t, mockProducer, len(wantMessages))
	testutil.Equal(t, wantMessages, messages, cmpopts.IgnoreFields(OpsFiMessage{}, "Timestamp"))
}

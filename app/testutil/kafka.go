package testutil

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	saramaMocks "github.com/IBM/sarama/mocks"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

var TestSaramaConfig = sarama.NewConfig()

const (
	CnctRefreshTopic  = "cnct-refreshes"
	AcctRefreshTopic  = "acct-refreshes"
	HoldRefreshTopic  = "hold-refreshes"
	TxnRefreshTopic   = "txn-refreshes"
	CnctResponseTopic = "cnct-responses"
	AcctResponseTopic = "acct-responses"
	HoldResponseTopic = "hold-responses"
	TxnResponseTopic  = "txn-responses"
	DeleteRetryTopic  = "delete-retries"
	BroadcastTopic    = "broadcasts"
)

var TestKafkaConfig = infra.KafkaConfig{
	CnctRefreshTopic:         infra.TopicConfig{Name: "cnct-refreshes", Replication: 1, Partitions: 1},
	AcctRefreshTopic:         infra.TopicConfig{Name: "acct-refreshes", Replication: 1, Partitions: 1},
	HoldRefreshTopic:         infra.TopicConfig{Name: "hold-refreshes", Replication: 1, Partitions: 1},
	TxnRefreshTopic:          infra.TopicConfig{Name: "txn-refreshes", Replication: 1, Partitions: 1},
	CnctResponseTopic:        infra.TopicConfig{Name: "cnct-responses", Replication: 1, Partitions: 1},
	AcctResponseTopic:        infra.TopicConfig{Name: "acct-responses", Replication: 1, Partitions: 1},
	HoldResponseTopic:        infra.TopicConfig{Name: "hold-responses", Replication: 1, Partitions: 1},
	TxnResponseTopic:         infra.TopicConfig{Name: "txn-responses", Replication: 1, Partitions: 1},
	DeleteRetryTopic:         infra.TopicConfig{Name: "delete-retries", Replication: 1, Partitions: 1},
	BroadcastTopic:           infra.TopicConfig{Name: "broadcasts", Replication: 1, Partitions: 1},
	CnctRefreshTopicGroupID:  uuid.NewString(),
	AcctRefreshTopicGroupID:  uuid.NewString(),
	HoldRefreshTopicGroupID:  uuid.NewString(),
	TxnRefreshTopicGroupID:   uuid.NewString(),
	CnctResponseTopicGroupID: uuid.NewString(),
	AcctResponseTopicGroupID: uuid.NewString(),
	HoldResponseTopicGroupID: uuid.NewString(),
	TxnResponseTopicGroupID:  uuid.NewString(),
	DeleteRetryTopicGroupID:  uuid.NewString(),
}

func init() {
	TestSaramaConfig.Version = sarama.V3_0_0_0

	TestSaramaConfig.Producer.Return.Errors = true
	TestSaramaConfig.Producer.Return.Successes = true
}

type KafkaTest struct {
	T            *testing.T
	TestProducer sarama.SyncProducer
	admin        sarama.ClusterAdmin
}

func NewKafkaTest(t *testing.T, topics []infra.Topic) *KafkaTest {
	t.Helper()

	testProducer, err := sarama.NewSyncProducer(KafkaContBrokers, TestSaramaConfig)
	require.NoError(t, err)

	admin, err := sarama.NewClusterAdmin(KafkaContBrokers, TestSaramaConfig)
	require.NoError(t, err)

	kafkaTest := &KafkaTest{
		T:            t,
		TestProducer: testProducer,
		admin:        admin,
	}
	kafkaTest.createKafkaTopics(topics)
	return kafkaTest
}

func (test *KafkaTest) Close() {
	test.TestProducer.Close()
	test.admin.Close()
}

func (test *KafkaTest) createKafkaTopics(topics []infra.Topic) {
	test.T.Helper()

	for _, topic := range topics {
		topicDetail := &sarama.TopicDetail{
			NumPartitions:     1,
			ReplicationFactor: 1,
		}
		_ = test.admin.DeleteTopic(topic)
		err := test.admin.CreateTopic(topic, topicDetail, false)
		require.NoError(test.T, err)
	}

	for {
		select {
		case <-time.After(time.Second):
			test.T.Log("create topics: checking if topic creation is finished")

			topicsMap, err := test.admin.ListTopics()
			require.NoError(test.T, err)

			isDoneCreating := true
			for _, topic := range topics {
				_, exists := topicsMap[topic]
				if !exists {
					isDoneCreating = false
				}
			}

			if isDoneCreating {
				test.T.Logf("create topics: %+v creation succeeded", topics)
				return
			}
		case <-test.T.Context().Done():
			test.T.Fatalf("create topics: timed out: %v", test.T.Context().Err())
		}
	}
}

func (test *KafkaTest) WaitConsumers(groupIDs []string) {
	test.T.Helper()

	for {
		select {
		case <-time.After(time.Second):
			test.T.Logf("await consumer: checking if groups %s are present", groupIDs)

			groupsMap, err := test.admin.ListConsumerGroups()
			require.NoError(test.T, err)

			isDoneStarting := true
			for _, group := range groupIDs {
				_, exists := groupsMap[group]
				if !exists {
					isDoneStarting = false
				}
			}

			if isDoneStarting {
				test.T.Logf("await consumer: %s started consuming groups", groupIDs)
				return
			}
		case <-test.T.Context().Done():
			test.T.Fatalf("await consumer: timed out waiting for groups %s: %v", test.T.Context().Err(), groupIDs)
		}
	}
}

func unmarshalProducerMessage[JSON any](msg *sarama.ProducerMessage) any {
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

func GetKafkaMockMessages(t *testing.T, mp *saramaMocks.AsyncProducer, count int) []any {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second*5)
	defer cancel()

	t.Logf("consuming mock producer messages: %v", count)

	var messages []any

	for range count {
		select {
		case m := <-mp.Successes():
			messages = append(messages, unmarshalProducerMessage[any](m))
		case <-ctx.Done():
			t.Fatalf("timed out while consuming mock producer messages: %v", ctx.Err())
		}
	}

	return messages
}

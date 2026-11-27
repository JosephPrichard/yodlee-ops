package testutil

import (
	"testing"
	"time"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
)

var TestKafkaConfig = sarama.NewConfig()

func init() {
	TestKafkaConfig.Version = sarama.V3_0_0_0

	TestKafkaConfig.Producer.Return.Errors = true
	TestKafkaConfig.Producer.Return.Successes = true
}

type KafkaTest struct {
	T            *testing.T
	TestProducer sarama.SyncProducer
	admin        sarama.ClusterAdmin
}

func NewKafkaTest(t *testing.T, topics []infra.Topic) *KafkaTest {
	t.Helper()

	testProducer, err := sarama.NewSyncProducer(KafkaContBrokers, TestKafkaConfig)
	require.NoError(t, err)

	admin, err := sarama.NewClusterAdmin(KafkaContBrokers, TestKafkaConfig)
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
		err := test.admin.DeleteTopic(string(topic))
		require.NoError(test.T, err)

		err = test.admin.CreateTopic(string(topic), topicDetail, false)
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
				_, exists := topicsMap[string(topic)]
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

package infra

import (
	"github.com/aws/aws-sdk-go-v2/aws"
)

type Topic = string

type TopicConfig struct {
	Name        Topic
	Partitions  int32
	Replication int16
}

type Bucket string

func (b Bucket) StringPtr() *string {
	return aws.String(string(b))
}

// Local Buckets Configuration is exposed as individual variables so they can be used in TESTs
const (
	LocalCnctBucket = "yodlee-ops-local-cnct-bucket"
	LocalAcctBucket = "yodlee-ops-local-acct-bucket"
	LocalHoldBucket = "yodlee-ops-local-hold-bucket"
	LocalTxnBucket  = "yodlee-ops-local-txn-bucket"
)

type BucketsConfig struct {
	CnctBucket Bucket
	AcctBucket Bucket
	HoldBucket Bucket
	TxnBucket  Bucket
}

var BucketsConfigMap = map[string]BucketsConfig{
	ProfileLocal: {
		CnctBucket: LocalCnctBucket,
		AcctBucket: LocalAcctBucket,
		HoldBucket: LocalHoldBucket,
		TxnBucket:  LocalTxnBucket,
	},
	ProfileTest: {
		CnctBucket: "yodlee-ops-test-cnct-bucket",
		AcctBucket: "yodlee-ops-test-acct-bucket",
		HoldBucket: "yodlee-ops-test-hold-bucket",
		TxnBucket:  "yodlee-ops-test-txn-bucket",
	},
	ProfileUat: {
		CnctBucket: "yodlee-ops-uat-cnct-bucket",
		AcctBucket: "yodlee-ops-uat-acct-bucket",
		HoldBucket: "yodlee-ops-uat-hold-bucket",
		TxnBucket:  "yodlee-ops-uat-txn-bucket",
	},
}

type KafkaConfig struct {
	CnctRefreshTopic  TopicConfig
	AcctRefreshTopic  TopicConfig
	HoldRefreshTopic  TopicConfig
	TxnRefreshTopic   TopicConfig
	CnctResponseTopic TopicConfig
	AcctResponseTopic TopicConfig
	HoldResponseTopic TopicConfig
	TxnResponseTopic  TopicConfig
	DeleteRetryTopic  TopicConfig
	BroadcastTopic    TopicConfig

	CnctRefreshTopicGroupID  string
	AcctRefreshTopicGroupID  string
	HoldRefreshTopicGroupID  string
	TxnRefreshTopicGroupID   string
	CnctResponseTopicGroupID string
	AcctResponseTopicGroupID string
	HoldResponseTopicGroupID string
	TxnResponseTopicGroupID  string
	DeleteRetryTopicGroupID  string
}

func (c KafkaConfig) TopicConfigs() []TopicConfig {
	return []TopicConfig{
		c.CnctRefreshTopic,
		c.AcctRefreshTopic,
		c.HoldRefreshTopic,
		c.TxnRefreshTopic,
		c.CnctResponseTopic,
		c.AcctResponseTopic,
		c.HoldResponseTopic,
		c.TxnResponseTopic,
		c.DeleteRetryTopic,
		c.BroadcastTopic,
	}
}

func (c KafkaConfig) Topics() []Topic {
	return []Topic{
		c.CnctRefreshTopic.Name,
		c.AcctRefreshTopic.Name,
		c.HoldRefreshTopic.Name,
		c.TxnRefreshTopic.Name,
		c.CnctResponseTopic.Name,
		c.AcctResponseTopic.Name,
		c.HoldResponseTopic.Name,
		c.TxnResponseTopic.Name,
		c.DeleteRetryTopic.Name,
		c.BroadcastTopic.Name,
	}
}

func (c KafkaConfig) Groups() []string {
	return []string{
		c.CnctRefreshTopicGroupID,
		c.AcctRefreshTopicGroupID,
		c.HoldRefreshTopicGroupID,
		c.TxnRefreshTopicGroupID,
		c.CnctResponseTopicGroupID,
		c.AcctResponseTopicGroupID,
		c.HoldResponseTopicGroupID,
		c.TxnResponseTopicGroupID,
		c.DeleteRetryTopicGroupID,
	}
}

const (
	CnctRefreshTopicGroupID  = "cnct-refreshes-consumer"
	AcctRefreshTopicGroupID  = "acct-refreshes-consumer"
	HoldRefreshTopicGroupID  = "hold-refreshes-consumer"
	TxnRefreshTopicGroupID   = "txn-refreshes-consumer"
	CnctResponseTopicGroupID = "cnct-responses-consumer"
	AcctResponseTopicGroupID = "acct-responses-consumer"
	HoldResponseTopicGroupID = "hold-responses-consumer"
	TxnResponseTopicGroupID  = "txn-responses-consumer"
	DeleteRetryTopicGroupID  = "delete-retry-consumer"
)

var KafkaConfigMap = map[string]KafkaConfig{
	ProfileLocal: {
		CnctRefreshTopic:  TopicConfig{Name: "local-cnct-refreshes", Partitions: 2, Replication: 1},
		AcctRefreshTopic:  TopicConfig{Name: "local-acct-refreshes", Partitions: 2, Replication: 1},
		HoldRefreshTopic:  TopicConfig{Name: "local-hold-refreshes", Partitions: 2, Replication: 1},
		TxnRefreshTopic:   TopicConfig{Name: "local-txn-refreshes", Partitions: 2, Replication: 1},
		CnctResponseTopic: TopicConfig{Name: "local-cnct-responses", Partitions: 2, Replication: 1},
		AcctResponseTopic: TopicConfig{Name: "local-acct-responses", Partitions: 2, Replication: 1},
		HoldResponseTopic: TopicConfig{Name: "local-hold-responses", Partitions: 2, Replication: 1},
		TxnResponseTopic:  TopicConfig{Name: "local-txn-responses", Partitions: 2, Replication: 1},

		DeleteRetryTopic: TopicConfig{Name: "local-delete-retries", Partitions: 2, Replication: 1},
		BroadcastTopic:   TopicConfig{Name: "local-broadcasts", Partitions: 1, Replication: 1},

		CnctRefreshTopicGroupID:  CnctRefreshTopicGroupID,
		AcctRefreshTopicGroupID:  AcctRefreshTopicGroupID,
		HoldRefreshTopicGroupID:  HoldRefreshTopicGroupID,
		TxnRefreshTopicGroupID:   TxnRefreshTopicGroupID,
		CnctResponseTopicGroupID: CnctResponseTopicGroupID,
		AcctResponseTopicGroupID: AcctResponseTopicGroupID,
		HoldResponseTopicGroupID: HoldResponseTopicGroupID,
		TxnResponseTopicGroupID:  TxnResponseTopicGroupID,
		DeleteRetryTopicGroupID:  DeleteRetryTopicGroupID,
	},
	ProfileTest: {
		CnctRefreshTopic:  TopicConfig{Name: "test-cnct-refreshes", Partitions: 4, Replication: 2},
		AcctRefreshTopic:  TopicConfig{Name: "test-acct-refreshes", Partitions: 4, Replication: 2},
		HoldRefreshTopic:  TopicConfig{Name: "test-hold-refreshes", Partitions: 4, Replication: 2},
		TxnRefreshTopic:   TopicConfig{Name: "test-txn-refreshes", Partitions: 4, Replication: 2},
		CnctResponseTopic: TopicConfig{Name: "test-cnct-responses", Partitions: 4, Replication: 2},
		AcctResponseTopic: TopicConfig{Name: "test-acct-responses", Partitions: 4, Replication: 2},
		HoldResponseTopic: TopicConfig{Name: "test-hold-responses", Partitions: 4, Replication: 2},
		TxnResponseTopic:  TopicConfig{Name: "test-txn-responses", Partitions: 4, Replication: 2},

		DeleteRetryTopic: TopicConfig{Name: "test-delete-retries", Partitions: 2, Replication: 2},
		BroadcastTopic:   TopicConfig{Name: "test-broadcasts", Partitions: 1, Replication: 1},

		CnctRefreshTopicGroupID:  CnctRefreshTopicGroupID,
		AcctRefreshTopicGroupID:  AcctRefreshTopicGroupID,
		HoldRefreshTopicGroupID:  HoldRefreshTopicGroupID,
		TxnRefreshTopicGroupID:   TxnRefreshTopicGroupID,
		CnctResponseTopicGroupID: CnctResponseTopicGroupID,
		AcctResponseTopicGroupID: AcctResponseTopicGroupID,
		HoldResponseTopicGroupID: HoldResponseTopicGroupID,
		TxnResponseTopicGroupID:  TxnResponseTopicGroupID,
		DeleteRetryTopicGroupID:  DeleteRetryTopicGroupID,
	},
	ProfileUat: {
		CnctRefreshTopic:  TopicConfig{Name: "uat-cnct-refreshes", Partitions: 8, Replication: 2},
		AcctRefreshTopic:  TopicConfig{Name: "uat-acct-refreshes", Partitions: 8, Replication: 2},
		HoldRefreshTopic:  TopicConfig{Name: "uat-hold-refreshes", Partitions: 8, Replication: 2},
		TxnRefreshTopic:   TopicConfig{Name: "uat-txn-refreshes", Partitions: 8, Replication: 2},
		CnctResponseTopic: TopicConfig{Name: "uat-cnct-responses", Partitions: 8, Replication: 2},
		AcctResponseTopic: TopicConfig{Name: "uat-acct-responses", Partitions: 8, Replication: 2},
		HoldResponseTopic: TopicConfig{Name: "uat-hold-responses", Partitions: 8, Replication: 2},
		TxnResponseTopic:  TopicConfig{Name: "uat-txn-responses", Partitions: 8, Replication: 2},

		DeleteRetryTopic: TopicConfig{Name: "uat-delete-retries", Partitions: 4, Replication: 2},
		BroadcastTopic:   TopicConfig{Name: "uat-broadcasts", Partitions: 1, Replication: 1},

		CnctRefreshTopicGroupID:  CnctRefreshTopicGroupID,
		AcctRefreshTopicGroupID:  AcctRefreshTopicGroupID,
		HoldRefreshTopicGroupID:  HoldRefreshTopicGroupID,
		TxnRefreshTopicGroupID:   TxnRefreshTopicGroupID,
		CnctResponseTopicGroupID: CnctResponseTopicGroupID,
		AcctResponseTopicGroupID: AcctResponseTopicGroupID,
		HoldResponseTopicGroupID: HoldResponseTopicGroupID,
		TxnResponseTopicGroupID:  TxnResponseTopicGroupID,
		DeleteRetryTopicGroupID:  DeleteRetryTopicGroupID,
	},
}

package infra

import (
	"github.com/aws/aws-sdk-go-v2/aws"
)

type Topic string

func (b Topic) String() string {
	return string(b)
}

type Bucket string

func (b Bucket) StringPtr() *string {
	return aws.String(string(b))
}

type Buckets struct {
	CnctBucket Bucket
	AcctBucket Bucket
	HoldBucket Bucket
	TxnBucket  Bucket
}

type ConsumerConfig struct {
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

func (c *ConsumerConfig) Groups() []string {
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
	CnctRefreshTopic  Topic = "cnct-refreshes"
	AcctRefreshTopic  Topic = "acct-refreshes"
	HoldRefreshTopic  Topic = "hold-refreshes"
	TxnRefreshTopic   Topic = "txn-refreshes"
	CnctResponseTopic Topic = "cnct-responses"
	AcctResponseTopic Topic = "acct-responses"
	HoldResponseTopic Topic = "hold-responses"
	TxnResponseTopic  Topic = "txn-responses"
	DeleteRetryTopic  Topic = "delete-retry"
	BroadcastTopic    Topic = "broadcast"

	CnctRefreshTopicGroupID  = "cnct-refreshes-group"
	AcctRefreshTopicGroupID  = "acct-refreshes-group"
	HoldRefreshTopicGroupID  = "hold-refreshes-group"
	TxnRefreshTopicGroupID   = "txn-refreshes-group"
	CnctResponseTopicGroupID = "cnct-responses-group"
	AcctResponseTopicGroupID = "acct-responses-group"
	HoldResponseTopicGroupID = "hold-responses-group"
	TxnResponseTopicGroupID  = "txn-responses-group"
	DeleteRetryTopicGroupID  = "delete-retry-group"
)

var DefaultConsumerConfig = ConsumerConfig{
	CnctRefreshTopicGroupID:  CnctRefreshTopicGroupID,
	AcctRefreshTopicGroupID:  AcctRefreshTopicGroupID,
	HoldRefreshTopicGroupID:  HoldRefreshTopicGroupID,
	TxnRefreshTopicGroupID:   TxnRefreshTopicGroupID,
	CnctResponseTopicGroupID: CnctResponseTopicGroupID,
	AcctResponseTopicGroupID: AcctResponseTopicGroupID,
	HoldResponseTopicGroupID: HoldResponseTopicGroupID,
	TxnResponseTopicGroupID:  TxnResponseTopicGroupID,
	DeleteRetryTopicGroupID:  DeleteRetryTopicGroupID,
}

var TopicList = []Topic{
	CnctRefreshTopic,
	AcctRefreshTopic,
	HoldRefreshTopic,
	TxnRefreshTopic,
	CnctResponseTopic,
	AcctResponseTopic,
	HoldResponseTopic,
	TxnResponseTopic,
	DeleteRetryTopic,
	BroadcastTopic,
}

var TopicConfigs = map[string]map[Topic]struct {
	Partitions  int32
	Replication int16
}{
	ProfileLocal: {
		CnctRefreshTopic:  {Partitions: 4, Replication: 1},
		AcctRefreshTopic:  {Partitions: 4, Replication: 1},
		HoldRefreshTopic:  {Partitions: 4, Replication: 1},
		TxnRefreshTopic:   {Partitions: 4, Replication: 1},
		CnctResponseTopic: {Partitions: 4, Replication: 1},
		AcctResponseTopic: {Partitions: 4, Replication: 1},
		HoldResponseTopic: {Partitions: 4, Replication: 1},
		TxnResponseTopic:  {Partitions: 4, Replication: 1},
		DeleteRetryTopic:  {Partitions: 4, Replication: 1},
		BroadcastTopic:    {Partitions: 4, Replication: 1},
	},
	ProfileTest: {
		CnctRefreshTopic:  {Partitions: 8, Replication: 2},
		AcctRefreshTopic:  {Partitions: 8, Replication: 2},
		HoldRefreshTopic:  {Partitions: 8, Replication: 2},
		TxnRefreshTopic:   {Partitions: 8, Replication: 2},
		CnctResponseTopic: {Partitions: 8, Replication: 2},
		AcctResponseTopic: {Partitions: 8, Replication: 2},
		HoldResponseTopic: {Partitions: 8, Replication: 2},
		TxnResponseTopic:  {Partitions: 8, Replication: 2},
		DeleteRetryTopic:  {Partitions: 8, Replication: 2},
		BroadcastTopic:    {Partitions: 8, Replication: 2},
	},
	ProfileUat: {
		CnctRefreshTopic:  {Partitions: 16, Replication: 2},
		AcctRefreshTopic:  {Partitions: 16, Replication: 2},
		HoldRefreshTopic:  {Partitions: 16, Replication: 2},
		TxnRefreshTopic:   {Partitions: 16, Replication: 2},
		CnctResponseTopic: {Partitions: 16, Replication: 2},
		AcctResponseTopic: {Partitions: 16, Replication: 2},
		HoldResponseTopic: {Partitions: 16, Replication: 2},
		TxnResponseTopic:  {Partitions: 16, Replication: 2},
		DeleteRetryTopic:  {Partitions: 16, Replication: 2},
		BroadcastTopic:    {Partitions: 16, Replication: 2},
	},
}

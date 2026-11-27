package testutil

import (
	"bytes"
	"testing"
	"time"
	"yodleeops/infra"

	"github.com/IBM/sarama"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
)

func SeedS3Buckets(t *testing.T, s3Client *s3.Client, buckets infra.Buckets) {
	// clear all objects already in the bucket
	for _, bucket := range []infra.Bucket{
		buckets.CnctBucket,
		buckets.AcctBucket,
		buckets.HoldBucket,
		buckets.TxnBucket,
	} {
		paginator := s3.NewListObjectVersionsPaginator(s3Client, &s3.ListObjectVersionsInput{
			Bucket: bucket.String(),
		})

		for paginator.HasMorePages() {
			output, err := paginator.NextPage(t.Context())
			require.NoError(t, err)

			// Collect object identifiers (key and version ID) for deletion
			var objectIdentifiers []types.ObjectIdentifier
			for _, object := range output.Versions {
				objectIdentifiers = append(objectIdentifiers, types.ObjectIdentifier{
					Key:       object.Key,
					VersionId: object.VersionId,
				})
			}
			for _, marker := range output.DeleteMarkers {
				objectIdentifiers = append(objectIdentifiers, types.ObjectIdentifier{
					Key:       marker.Key,
					VersionId: marker.VersionId,
				})
			}
			if len(objectIdentifiers) == 0 {
				continue
			}

			deleteInput := &s3.DeleteObjectsInput{
				Bucket: bucket.String(),
				Delete: &types.Delete{
					Objects: objectIdentifiers,
					Quiet:   aws.Bool(true), // Set to true to only return errors in the response
				},
			}
			_, err = s3Client.DeleteObjects(t.Context(), deleteInput)
			require.NoError(t, err)
		}
	}

	// seed the bucket with data to test deletions AND to ensure that inserts handle existing keys properly
	// "body" can be anything because insertion does not look at this information
	for _, record := range []struct {
		Bucket infra.Bucket
		Key    string
	}{
		// CnctBucket
		{Bucket: buckets.CnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: buckets.CnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: buckets.CnctBucket, Key: "p1/1/20/2025-06-14"},
		{Bucket: buckets.CnctBucket, Key: "p1/1/30/2025-06-15"},

		// AcctBucket
		{Bucket: buckets.AcctBucket, Key: "p1/1/10/100/2025-06-12"},
		{Bucket: buckets.AcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: buckets.AcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: buckets.AcctBucket, Key: "p2/1/30/400/2025-06-15"},

		// HoldBucket
		{Bucket: buckets.HoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		{Bucket: buckets.HoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: buckets.HoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: buckets.HoldBucket, Key: "p2/1/200/2000/2025-06-15"},

		// TxnBucket
		{Bucket: buckets.TxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		{Bucket: buckets.TxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: buckets.TxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: buckets.TxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
	} {
		_, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
			Bucket: record.Bucket.String(),
			Key:    aws.String(record.Key),
			Body:   bytes.NewReader([]byte("test")),
		})
		require.NoError(t, err)
	}
}

func CreateKafkaTopics(t *testing.T, topics []infra.Topic, kafkaConfig *sarama.Config) {
	admin, err := sarama.NewClusterAdmin(KafkaContBrokers, kafkaConfig)
	if err != nil {
		t.Fatalf("create topics: failed to create cluster admin: %v", err)
	}
	defer admin.Close()

	for _, topic := range topics {
		topicDetail := &sarama.TopicDetail{
			NumPartitions:     1,
			ReplicationFactor: 1,
		}
		err := admin.DeleteTopic(string(topic))
		if err != nil {
			t.Fatalf("create topics: failed to delete topic %s: %v", topic, err)
		}
		err = admin.CreateTopic(string(topic), topicDetail, false)
		if err != nil {
			t.Fatalf("create topics: failed to create topic %s: %v", topic, err)
		}
	}

	for {
		select {
		case <-time.After(time.Second):
			t.Log("create topics: checking if topic creation is finished")

			topicsMap, err := admin.ListTopics()
			if err != nil {
				t.Fatalf("create topics: failed to wait for topics creation %s: %v", topics, err)
			}

			isDoneCreating := true
			for _, topic := range topics {
				_, exists := topicsMap[string(topic)]
				if !exists {
					isDoneCreating = false
				}
			}

			if isDoneCreating {
				t.Logf("create topics: %+v creation succeeded", topics)
				return
			}
		case <-t.Context().Done():
			t.Fatalf("create topics: timed out: %v", t.Context().Err())
		}
	}
}

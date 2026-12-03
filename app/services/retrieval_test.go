package svc

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"
	"yodleeops/infra"
	"yodleeops/testutil"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var retrievalTestBucketMembers = []testutil.BucketMember{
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

// setupRetrievalTest sets up a modular (INTEGRATION) test for S3 RETRIEVAL logic
func setupRetrievalTest(t *testing.T) *State {
	s3Client := testutil.NewVirtualS3Client(t, retrievalTestBucketMembers) // Virtualized S3

	state := &State{S3Client: s3Client}
	state.S3Client.PaginationLen = aws.Int32(1) // testing ListObjectsV2 pagination.

	return state
}

var opsFiMetadataCmpOpts = []cmp.Option{
	cmpopts.IgnoreFields(OpsFiMetadata{}, "LastUpdated", "LastModified"),
	cmpopts.IgnoreFields(ListFiMetadataResult{}, "Cursor"),
}

func TestGetListFiMetadataByProfileIDs(t *testing.T) {
	state := setupRetrievalTest(t)

	for _, test := range []struct {
		name           string
		queries        []ListFiMetadataQuery
		bucket         infra.Bucket
		wantOpsGeneric []OpsFiMetadata
	}{
		{
			name:    "selecting without cursor",
			queries: []ListFiMetadataQuery{{ProfileID: "p1/1/10"}},
			bucket:  infra.LocalAcctBucket,
			wantOpsGeneric: []OpsFiMetadata{
				{
					Key:               "p1/1/10/100/2025-06-12",
					LastModified:      time.Date(2026, 2, 26, 4, 7, 44, 0, time.UTC),
					ProfileID:         "p1",
					ProviderAccountID: "1",
					PartyIDTypeCd:     "10",
					AccountID:         "100",
				},
			},
		},
		{
			name:    "selecting without cursor",
			queries: []ListFiMetadataQuery{{ProfileID: "p1"}, {ProfileID: "p2"}},
			bucket:  infra.LocalAcctBucket,
			wantOpsGeneric: []OpsFiMetadata{
				{
					Key:               "p2/1/20/200/2025-06-14",
					ProfileID:         "p2",
					ProviderAccountID: "1",
					PartyIDTypeCd:     "20",
					AccountID:         "200",
				},
				{
					Key:               "p1/1/10/100/2025-06-12",
					ProfileID:         "p1",
					ProviderAccountID: "1",
					PartyIDTypeCd:     "10",
					AccountID:         "100",
				},
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := Context{Context: t.Context(), State: state}

			result, err := ListFiMetadataByProfileIDs(ctx, test.bucket, test.queries)
			require.NoError(t, err)

			testutil.Equal(t, test.wantOpsGeneric, result.OpsFiMetadata, opsFiMetadataCmpOpts...)
			assert.NotEmpty(t, result.Cursor)
		})
	}
}

func TestListFiMetadataByProfileIDs_Pagination(t *testing.T) {
	state := setupRetrievalTest(t)

	ctx := Context{Context: t.Context(), State: state}

	const MaxPages = 10 // hard cap to prevent infinite loops for logic errors.
	cursor := []string{"", ""}

	var results []ListFiMetadataResult

	for range MaxPages {
		queries := []ListFiMetadataQuery{{ProfileID: "p1", ContinuationToken: cursor[0]}, {ProfileID: "p2", ContinuationToken: cursor[1]}}

		result, err := ListFiMetadataByProfileIDs(ctx, infra.LocalAcctBucket, queries)
		require.NoError(t, err)

		results = append(results, result)

		cursor = result.Cursor
		if len(cursor) == 0 {
			break
		}
	}

	// assert: only 2 pages, and each page has the data we expect.
	wantOpsGenerics := []ListFiMetadataResult{
		{OpsFiMetadata: []OpsFiMetadata{
			{
				Key:               "p2/1/20/200/2025-06-14",
				ProfileID:         "p2",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "20",
				AccountID:         "200",
			},
			{
				Key:               "p1/1/10/100/2025-06-12",
				ProfileID:         "p1",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "10",
				AccountID:         "100",
			},
		}},
		{OpsFiMetadata: []OpsFiMetadata{
			{
				Key:               "p2/1/30/400/2025-06-15",
				ProfileID:         "p2",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "30",
				AccountID:         "400",
			},
			{
				Key:               "p1/1/10/100/2025-06-13",
				ProfileID:         "p1",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "10",
				AccountID:         "100",
			},
		}},
	}
	testutil.Equal(t, wantOpsGenerics, results, opsFiMetadataCmpOpts...)
}

func TestGetFiObject(t *testing.T) {
	testKey := "p1/1/100/3000/2025-06-12T00:14:37Z"
	testBody := OpsFiGeneric{
		OpsFiMessage: OpsFiMessage{
			ProfileID:   "p1",
			Timestamp:   time.Date(2025, 6, 12, 0, 15, 00, 0, time.UTC),
			OriginTopic: testutil.TxnResponseTopic,
		},
		Data: map[string]json.RawMessage{
			"key": json.RawMessage(`"value"`),
		},
	}

	state := setupRetrievalTest(t)

	ctx := Context{Context: t.Context(), State: state}

	_, err := state.S3Client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(infra.LocalTxnBucket),
		Key:    aws.String(testKey),
		Body:   bytes.NewReader(MustEncodeJson(t, testBody)),
	})
	require.NoError(t, err)

	object, err := GetFiObject(ctx, infra.LocalTxnBucket, testKey)
	require.NoError(t, err)

	wantOpsFiGeneric := OpsFiGeneric{
		OpsFiMessage: OpsFiMessage{
			ProfileID:   "p1",
			Timestamp:   time.Date(2025, 6, 12, 0, 15, 00, 0, time.UTC),
			OriginTopic: testutil.TxnResponseTopic,
		},
		Data: map[string]json.RawMessage{
			"key": json.RawMessage(`"value"`),
		},
	}
	testutil.Equal(t, wantOpsFiGeneric, object)
}

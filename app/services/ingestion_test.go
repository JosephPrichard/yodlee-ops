package svc

import (
	"context"
	"fmt"
	"math/rand"
	"testing"
	"time"
	"yodleeops/external/yodlee"
	"yodleeops/infra"
	"yodleeops/testutil/fakes"

	"yodleeops/testutil"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var fiMessageOpts = []cmp.Option{cmpopts.IgnoreFields(OpsFiMessage{}, "Timestamp")}

var ingestionTestBucketMembers = []testutil.BucketMember{
	// CnctBucket
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
	{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},

	// AcctBucket
	{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-12"},
	{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-13"},
	{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/200/2025-06-14"},
	{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/300/2025-06-14"},
	{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
	{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},

	// HoldBucket
	{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
	{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
	{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/1000/2025-06-14"},
	{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/2000/2025-06-14"},
	{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
	{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},

	// TxnBucket
	{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/1000/2025-06-13T02:48:09Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/2000/2025-06-14T07:06:18Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
	{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
}

// setupIngestionTest sets up a modular (INTEGRATION) test for S3 INSERTION logic
func setupIngestionTest(t *testing.T, opts ...func(*State)) *State {
	return setupIngestionTestSeeded(t, ingestionTestBucketMembers, opts...)
}

func setupIngestionTestSeeded(t *testing.T, preconditions []testutil.BucketMember, opts ...func(*State)) *State {
	s3Client := testutil.NewVirtualS3Client(t, preconditions) // Virtualized S3

	state := &State{S3Client: s3Client, KafkaConfig: testutil.TestKafkaConfig, GetTime: time.Now}
	state.S3Client.PaginationLen = aws.Int32(1) // testing ListObjectsV2 pagination.

	for _, opt := range opts {
		opt(state)
	}

	return state
}

func TestIngestCnctResponses(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	putResults := IngestCnctResponses(stateCtx, "p1", &yodlee.ProviderAccountResponse{
		ProviderAccount: []*yodlee.ProviderAccount{
			{
				ID:          1,
				LastUpdated: "2025-06-12",
				RequestID:   "REQUEST",
			},
			{
				ID:          100,
				LastUpdated: "2025-06-13",
				RequestID:   "REQUEST",
			},
			nil,
		},
	})
	assert.Equal(t, 2, len(putResults))

	wantObjects := []testutil.WantObject[OpsProviderAccount]{
		{
			Bucket: infra.LocalCnctBucket,
			Key:    "p1/1/1/2025-06-12",
			Value: OpsProviderAccount{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctResponseTopic},
				Data:         &yodlee.ProviderAccount{ID: 1, LastUpdated: "2025-06-12", RequestID: "REQUEST"},
			},
		},
		{
			Bucket: infra.LocalCnctBucket,
			Key:    "p1/1/100/2025-06-13",
			Value: OpsProviderAccount{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctResponseTopic},
				Data:         &yodlee.ProviderAccount{ID: 100, LastUpdated: "2025-06-13", RequestID: "REQUEST"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)
}

//func TestIngestCnctResponses(t *testing.T) {
//
//}

func TestIngestAcctResponses(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	putResults := IngestAcctResponses(stateCtx, "p1", &yodlee.AccountResponse{
		Account: []*yodlee.Account{
			nil,
			{
				ProviderAccountID: 1,
				ID:                1,
				LastUpdated:       "2025-06-12",
				AccountName:       "Checking Data",
			},
			{
				ProviderAccountID: 100,
				ID:                200,
				LastUpdated:       "2025-06-13",
				AccountName:       "Savings Data",
			},
		},
	})
	assert.Equal(t, 2, len(putResults))

	wantObjects := []testutil.WantObject[OpsAccount]{
		{
			Bucket: infra.LocalAcctBucket,
			Key:    "p1/1/1/1/2025-06-12",
			Value: OpsAccount{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.AcctResponseTopic},
				Data:         &yodlee.Account{ProviderAccountID: 1, ID: 1, LastUpdated: "2025-06-12", AccountName: "Checking Data"},
			},
		},
		{
			Bucket: infra.LocalAcctBucket,
			Key:    "p1/1/100/200/2025-06-13",
			Value: OpsAccount{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.AcctResponseTopic},
				Data:         &yodlee.Account{ProviderAccountID: 100, ID: 200, LastUpdated: "2025-06-13", AccountName: "Savings Data"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)
}

func TestIngestHoldResponses(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	putResults := IngestHoldResponses(stateCtx, "p1", &yodlee.HoldingResponse{
		Holding: []*yodlee.Holding{
			{
				AccountID:   1,
				ID:          1,
				LastUpdated: "2025-06-12",
				HoldingType: "Security",
			},
			{
				AccountID:   200,
				ID:          100,
				LastUpdated: "2025-06-13",
				HoldingType: "Stock",
			},
			nil,
		},
	})
	assert.Equal(t, 2, len(putResults))

	wantObjects := []testutil.WantObject[OpsHolding]{
		{
			Bucket: infra.LocalHoldBucket,
			Key:    "p1/1/1/1/2025-06-12",
			Value: OpsHolding{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.HoldResponseTopic},
				Data:         &yodlee.Holding{AccountID: 1, ID: 1, LastUpdated: "2025-06-12", HoldingType: "Security"},
			},
		},
		{
			Bucket: infra.LocalHoldBucket,
			Key:    "p1/1/200/100/2025-06-13",
			Value: OpsHolding{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.HoldResponseTopic},
				Data:         &yodlee.Holding{AccountID: 200, ID: 100, LastUpdated: "2025-06-13", HoldingType: "Stock"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)
}

func TestIngestTxnResponses(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	putResults := IngestTxnResponses(stateCtx, "p1", &yodlee.TransactionResponse{
		Transaction: []*yodlee.TransactionWithDateTime{
			{
				AccountID:   1,
				ID:          1,
				Date:        "2025-06-11T07:06:18Z",
				CheckNumber: "123",
			},
			nil,
			{
				AccountID:   200,
				ID:          200,
				Date:        "2025-06-13T07:06:18Z",
				CheckNumber: "123",
			},
		},
	})
	assert.Equal(t, 2, len(putResults))

	wantObjects := []testutil.WantObject[OpsTransaction]{
		{
			Bucket: infra.LocalTxnBucket,
			Key:    "p1/1/1/1/2025-06-11T07:06:18Z",
			Value: OpsTransaction{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.TxnResponseTopic},
				Data:         &yodlee.TransactionWithDateTime{AccountID: 1, ID: 1, Date: "2025-06-11T07:06:18Z", CheckNumber: "123"},
			},
		},
		{
			Bucket: infra.LocalTxnBucket,
			Key:    "p1/1/200/200/2025-06-13T07:06:18Z",
			Value: OpsTransaction{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.TxnResponseTopic},
				Data:         &yodlee.TransactionWithDateTime{AccountID: 200, ID: 200, Date: "2025-06-13T07:06:18Z", CheckNumber: "123"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)
}

func TestIngestCnctRefreshes(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	result := IngestCnctRefreshes(stateCtx, "p1", []*yodlee.DataExtractsProviderAccount{
		nil,
		{
			IsDeleted: new(true),
			ID:        10,
		},
		{
			IsDeleted: new(true),
			ID:        20,
		},
		{
			ID:          99,
			LastUpdated: "2025-06-13",
			RequestID:   "REQUEST",
		},
	})
	assert.Equal(t, 1, len(result.PutResults))
	require.Empty(t, result.DeleteErrors)

	wantObjects := []testutil.WantObject[OpsProviderAccountRefresh]{
		{
			Bucket: infra.LocalCnctBucket,
			Key:    "p1/1/99/2025-06-13",
			Value: OpsProviderAccountRefresh{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctRefreshTopic},
				Data:         &yodlee.DataExtractsProviderAccount{ID: 99, LastUpdated: "2025-06-13", RequestID: "REQUEST"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)

	// removed keys are commented.
	wantKeys := []testutil.WantKey{
		// CnctBucket
		//{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
		//{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
		//{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/99/2025-06-13"},

		// AcctBucket
		//{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-12"},
		//{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-13"},
		//{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/200/2025-06-14"},
		//{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/300/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},

		// HoldBucket
		//{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		//{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		//{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/1000/2025-06-14"},
		//{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/2000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},

		// TxnBucket
		//{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		//{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		//{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/1000/2025-06-13T02:48:09Z"},
		//{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
	}
	assert.ElementsMatch(t, wantKeys, testutil.GetAllKeys(t, state.S3Client))
}

func TestIngestCnctRefreshes_ConcurrentDeletes(t *testing.T) {
	const cnctsCount = 25
	const acctsPerCnct = 4

	var preconditions []testutil.BucketMember
	var cncts []*yodlee.DataExtractsProviderAccount

	for range cnctsCount {
		cnctID := rand.Uint32()
		cnctPrefix := fmt.Sprintf("p1/1/%d", cnctID)
		cnctKey := fmt.Sprintf("%s/2025-01-01", cnctPrefix)

		preconditions = append(preconditions, testutil.BucketMember{Bucket: infra.LocalCnctBucket, Key: cnctKey})

		for range acctsPerCnct {
			acctID := rand.Uint32()
			acctPrefix := fmt.Sprintf("%s/%d", cnctPrefix, acctID)
			acctKey := fmt.Sprintf("%s/2025-01-01", acctPrefix)

			preconditions = append(preconditions, testutil.BucketMember{Bucket: infra.LocalAcctBucket, Key: acctKey})
		}

		cncts = append(cncts, &yodlee.DataExtractsProviderAccount{
			IsDeleted: new(true),
			ID:        int64(cnctID),
		})
	}

	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTestSeeded(t, preconditions)
	stateCtx := Context{Context: ctx, State: state}

	result := IngestCnctRefreshes(stateCtx, "p1", cncts)
	require.Empty(t, result.DeleteErrors)
}

func TestIngestAcctRefreshes(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	result := IngestAcctsRefreshes(stateCtx, "p1", []*yodlee.DataExtractsAccount{
		{
			IsDeleted:         new(true),
			ProviderAccountID: 10,
			ID:                100,
		},
		{
			ProviderAccountID: 99,
			ID:                999,
			LastUpdated:       "2025-06-13",
			AccountName:       "Savings Data",
		},
		nil,
	})
	assert.Equal(t, 1, len(result.PutResults))
	require.Empty(t, result.DeleteErrors)

	wantObjects := []testutil.WantObject[OpsAccountRefresh]{
		{
			Bucket: infra.LocalAcctBucket,
			Key:    "p1/1/99/999/2025-06-13",
			Value: OpsAccountRefresh{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.AcctRefreshTopic},
				Data:         &yodlee.DataExtractsAccount{ProviderAccountID: 99, ID: 999, LastUpdated: "2025-06-13", AccountName: "Savings Data"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)

	// removed keys are commented.
	wantKeys := []testutil.WantKey{
		// CnctBucket
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},

		// AcctBucket
		//{Bucket: testutil.AcctBucket, Key: "p1/1/10/100/2025-06-12"},
		//{Bucket: testutil.AcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/300/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/99/999/2025-06-13"},

		// HoldBucket
		//{Bucket: testutil.HoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		//{Bucket: testutil.HoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/2000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},

		// TxnBucket
		//{Bucket: testutil.TxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		//{Bucket: testutil.TxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/1000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
	}
	assert.ElementsMatch(t, wantKeys, testutil.GetAllKeys(t, state.S3Client))
}

func TestIngestAcctRefreshes_ConcurrentDeletes(t *testing.T) {
	const acctsCount = 25
	const childPerCnct = 4

	var preconditions []testutil.BucketMember
	var accts []*yodlee.DataExtractsAccount

	for range acctsCount {
		acctID := rand.Uint32()
		acctPrefix := fmt.Sprintf("p1/1/1/%d", acctID)
		acctKey := fmt.Sprintf("%s/2025-01-01", acctPrefix)

		preconditions = append(preconditions, testutil.BucketMember{Bucket: infra.LocalAcctBucket, Key: acctKey})

		for range childPerCnct {
			childID := rand.Uint32()
			childKey := fmt.Sprintf("%s/%d/2025-01-01", acctPrefix, childID)

			preconditions = append(preconditions, testutil.BucketMember{Bucket: infra.LocalTxnBucket, Key: childKey})
			preconditions = append(preconditions, testutil.BucketMember{Bucket: infra.LocalHoldBucket, Key: childKey})
		}

		accts = append(accts, &yodlee.DataExtractsAccount{
			IsDeleted: new(true),
			ID:        int64(acctID),
		})
	}

	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTestSeeded(t, preconditions)
	stateCtx := Context{Context: ctx, State: state}

	result := IngestAcctsRefreshes(stateCtx, "p1", accts)
	require.Empty(t, result.DeleteErrors)
}

func TestIngestTxnRefreshes(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	result := IngestTxnRefreshes(stateCtx, "p1", []*yodlee.DataExtractsTransaction{
		{
			IsDeleted: new(true),
			AccountID: 100,
			ID:        3000,
		},
		nil,
		{
			AccountID:   999,
			ID:          9999,
			Date:        "2025-06-13T07:06:18Z",
			CheckNumber: "123",
		},
	})
	assert.Equal(t, 1, len(result.PutResults))
	require.Empty(t, result.DeleteErrors)

	wantObjects := []testutil.WantObject[OpsTransactionRefresh]{
		{
			Bucket: infra.LocalTxnBucket,
			Key:    "p1/1/999/9999/2025-06-13T07:06:18Z",
			Value: OpsTransactionRefresh{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.TxnRefreshTopic},
				Data:         &yodlee.DataExtractsTransaction{AccountID: 999, ID: 9999, Date: "2025-06-13T07:06:18Z", CheckNumber: "123"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)

	// removed keys are commented.
	wantKeys := []testutil.WantKey{
		// CnctBucket
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},

		// AcctBucket
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-12"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/300/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},

		// HoldBucket
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/2000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},

		// TxnBucket
		//{Bucket: testutil.TxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		//{Bucket: testutil.TxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/1000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/999/9999/2025-06-13T07:06:18Z"},
	}
	assert.ElementsMatch(t, wantKeys, testutil.GetAllKeys(t, state.S3Client))
}

func TestIngestHoldRefreshes(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	result := IngestHoldRefreshes(stateCtx, "p1", []*yodlee.DataExtractsHolding{
		// holdings can't be deleted individually (only the account that contains the holdings can be deleted).
		//{
		//	IsDeleted:   true,
		//	ExtnAcctID:  "a1",
		//	ExtnHoldID:  "h1",
		//},
		{
			AccountID:   999,
			ID:          9999,
			LastUpdated: "2025-06-13",
			HoldingType: "Stock",
		},
		nil,
	})
	assert.Equal(t, 1, len(result.PutResults))
	require.Empty(t, result.DeleteErrors)

	wantObjects := []testutil.WantObject[OpsHoldingRefresh]{
		{
			Bucket: infra.LocalHoldBucket,
			Key:    "p1/1/999/9999/2025-06-13",
			Value: OpsHoldingRefresh{
				OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.HoldRefreshTopic},
				Data:         &yodlee.DataExtractsHolding{AccountID: 999, ID: 9999, LastUpdated: "2025-06-13", HoldingType: "Stock"},
			},
		},
	}
	testutil.AssertObjects(t, &state.S3Client, wantObjects, fiMessageOpts...)

	// removed keys are commented.
	wantKeys := []testutil.WantKey{
		// CnctBucket
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},

		// AcctBucket
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-12"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/300/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},

		// HoldBucket
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/2000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/999/9999/2025-06-13"},

		// TxnBucket
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/1000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
	}
	assert.ElementsMatch(t, wantKeys, testutil.GetAllKeys(t, state.S3Client))
}

func TestIngestDeleteRetries(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	state := setupIngestionTest(t)
	stateCtx := Context{Context: ctx, State: state}

	results := IngestDeleteRetries(stateCtx, []DeleteRetry{
		{
			Kind:   ListKind,
			Bucket: infra.LocalAcctBucket,
			Prefix: "p1/1/10",
		},
		{
			Kind:   DeleteKind,
			Bucket: infra.LocalTxnBucket,
			Keys:   []string{"p1/1/100/3000/2025-06-12T00:14:37Z", "p1/1/100/3000/2025-06-12T02:48:09Z"},
		},
	})
	require.Empty(t, results)

	// removed keys are commented.
	wantKeys := []testutil.WantKey{
		// CnctBucket
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-12"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/10/2025-06-13"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/20/2025-06-14"},
		{Bucket: infra.LocalCnctBucket, Key: "p1/1/30/2025-06-15"},

		// AcctBucket
		//{Bucket: testutil.AcctBucket, Key: "p1/1/10/100/2025-06-12"},
		//{Bucket: testutil.AcctBucket, Key: "p1/1/10/100/2025-06-13"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p1/1/20/300/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/20/200/2025-06-14"},
		{Bucket: infra.LocalAcctBucket, Key: "p2/1/30/400/2025-06-15"},

		// HoldBucket
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-12"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/100/1000/2025-06-13"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p1/1/200/2000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/100/1000/2025-06-14"},
		{Bucket: infra.LocalHoldBucket, Key: "p2/1/200/2000/2025-06-15"},

		// TxnBucket
		//{Bucket: testutil.TxnBucket, Key: "p1/1/100/3000/2025-06-12T00:14:37Z"},
		//{Bucket: testutil.TxnBucket, Key: "p1/1/100/3000/2025-06-12T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/1000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p1/1/200/2000/2025-06-14T07:06:18Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/100/3000/2025-06-13T02:48:09Z"},
		{Bucket: infra.LocalTxnBucket, Key: "p2/1/200/2000/2025-06-14T07:06:18Z"},
	}
	assert.ElementsMatch(t, wantKeys, testutil.GetAllKeys(t, state.S3Client))
}

func putResultOpts[T any]() []cmp.Option {
	var value T
	return []cmp.Option{
		cmpopts.IgnoreFields(OpsFiMessage{}, "Timestamp"),
		cmpopts.IgnoreFields(value, "Err"),
	}
}

func TestIngest_PutFailure(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	setupTest := func(failKey string) *State {
		state := setupIngestionTest(t, func(state *State) {
			state.S3Client = fakes.NewBadS3Client(state.S3Client, fakes.BadS3Config{
				FailPutKey: failKey,
			})
		})
		return state
	}

	t.Run("CnctResponse", func(t *testing.T) {
		failKey := "p1/1/90/2025-06-12"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := &yodlee.ProviderAccountResponse{
			ProviderAccount: []*yodlee.ProviderAccount{
				{
					ID:          90,
					LastUpdated: "2025-06-12",
					RequestID:   "REQUEST",
				},
			},
		}
		putResults := IngestCnctResponses(stateCtx, "p1", input)

		want := []PutResult[OpsProviderAccount]{
			{
				Key:   failKey,
				Input: OpsProviderAccount{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctResponseTopic}, Data: input.ProviderAccount[0]},
			},
		}
		testutil.Equal(t, want, putResults, putResultOpts[PutResult[OpsProviderAccount]]()...)
	})

	t.Run("AcctResponse", func(t *testing.T) {
		failKey := "p1/1/90/900/2025-06-12"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := &yodlee.AccountResponse{
			Account: []*yodlee.Account{
				{
					ProviderAccountID: 90,
					ID:                900,
					LastUpdated:       "2025-06-12",
					AccountName:       "Checking Data",
				},
			},
		}
		putResults := IngestAcctResponses(stateCtx, "p1", input)

		want := []PutResult[OpsAccount]{
			{
				Key:   failKey,
				Input: OpsAccount{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.AcctResponseTopic}, Data: input.Account[0]},
			},
		}
		testutil.Equal(t, want, putResults, putResultOpts[PutResult[OpsAccount]]()...)
	})

	t.Run("HoldResponse", func(t *testing.T) {
		failKey := "p1/1/900/9000/2025-06-12"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := &yodlee.HoldingResponse{
			Holding: []*yodlee.Holding{
				{
					AccountID:   900,
					ID:          9000,
					LastUpdated: "2025-06-12",
					HoldingType: "Security",
				},
			},
		}
		putResults := IngestHoldResponses(stateCtx, "p1", input)

		want := []PutResult[OpsHolding]{
			{
				Key:   failKey,
				Input: OpsHolding{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.HoldResponseTopic}, Data: input.Holding[0]},
			},
		}
		testutil.Equal(t, want, putResults, putResultOpts[PutResult[OpsHolding]]()...)
	})

	t.Run("TxnResponse", func(t *testing.T) {
		failKey := "p1/1/900/9000/2025-06-11T07:06:18Z"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := &yodlee.TransactionResponse{
			Transaction: []*yodlee.TransactionWithDateTime{
				{
					AccountID:   900,
					ID:          9000,
					Date:        "2025-06-11T07:06:18Z",
					CheckNumber: "123",
				},
			},
		}
		putResults := IngestTxnResponses(stateCtx, "p1", input)

		want := []PutResult[OpsTransaction]{
			{
				Key:   failKey,
				Input: OpsTransaction{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.TxnResponseTopic}, Data: input.Transaction[0]},
			},
		}
		testutil.Equal(t, want, putResults, putResultOpts[PutResult[OpsTransaction]]()...)
	})

	t.Run("CnctRefresh", func(t *testing.T) {
		failKey := "p1/1/90/2025-06-12"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := []*yodlee.DataExtractsProviderAccount{
			{
				ID:          90,
				LastUpdated: "2025-06-12",
				RequestID:   "REQUEST",
			},
		}
		result := IngestCnctRefreshes(stateCtx, "p1", input)

		want := RefreshResult[OpsProviderAccountRefresh]{
			PutResults: []PutResult[OpsProviderAccountRefresh]{
				{
					Key:   failKey,
					Input: OpsProviderAccountRefresh{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.CnctRefreshTopic}, Data: input[0]},
				},
			},
		}
		testutil.Equal(t, want, result, putResultOpts[PutResult[OpsProviderAccountRefresh]]()...)
	})

	t.Run("AcctRefresh", func(t *testing.T) {
		failKey := "p1/1/90/900/2025-06-12"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := []*yodlee.DataExtractsAccount{
			{
				ProviderAccountID: 90,
				ID:                900,
				LastUpdated:       "2025-06-12",
				AccountName:       "Checking Data",
			},
		}

		result := IngestAcctsRefreshes(stateCtx, "p1", input)

		want := RefreshResult[OpsAccountRefresh]{
			PutResults: []PutResult[OpsAccountRefresh]{
				{
					Key:   failKey,
					Input: OpsAccountRefresh{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.AcctRefreshTopic}, Data: input[0]},
				},
			},
		}
		testutil.Equal(t, want, result, putResultOpts[PutResult[OpsAccountRefresh]]()...)
	})

	t.Run("HoldRefresh", func(t *testing.T) {
		failKey := "p1/1/900/9000/2025-06-12"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := []*yodlee.DataExtractsHolding{
			{
				AccountID:   900,
				ID:          9000,
				LastUpdated: "2025-06-12",
				HoldingType: "Security",
			},
		}

		result := IngestHoldRefreshes(stateCtx, "p1", input)

		want := RefreshResult[OpsHoldingRefresh]{
			PutResults: []PutResult[OpsHoldingRefresh]{
				{
					Key:   failKey,
					Input: OpsHoldingRefresh{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.HoldRefreshTopic}, Data: input[0]},
				},
			},
		}
		testutil.Equal(t, want, result, putResultOpts[PutResult[OpsHoldingRefresh]]()...)
	})

	t.Run("TxnRefresh", func(t *testing.T) {
		failKey := "p1/1/900/9000/2025-06-11T07:06:18Z"
		state := setupTest(failKey)
		stateCtx := Context{Context: ctx, State: state}

		input := []*yodlee.DataExtractsTransaction{
			{
				AccountID:   900,
				ID:          9000,
				Date:        "2025-06-11T07:06:18Z",
				CheckNumber: "123",
			},
		}

		result := IngestTxnRefreshes(stateCtx, "p1", input)

		want := RefreshResult[OpsTransactionRefresh]{
			PutResults: []PutResult[OpsTransactionRefresh]{
				{
					Key:   failKey,
					Input: OpsTransactionRefresh{OpsFiMessage: OpsFiMessage{ProfileID: "p1", OriginTopic: testutil.TxnRefreshTopic}, Data: input[0]},
				},
			},
		}
		testutil.Equal(t, want, result, putResultOpts[PutResult[OpsTransactionRefresh]]()...)
	})
}

var deleteResultOpts = []cmp.Option{cmpopts.IgnoreFields(DeleteResult{}, "Err")}

func TestIngest_RefreshDeleteFailure(t *testing.T) {
	ctx := context.WithValue(t.Context(), "trace", t.Name())

	t.Run("CnctRefresh", func(t *testing.T) {
		state := setupIngestionTest(t, func(state *State) {
			state.S3Client = fakes.NewBadS3Client(state.S3Client, fakes.BadS3Config{
				FailListPrefix: map[infra.Bucket]string{
					infra.LocalTxnBucket: "p1/1/100", // fail to list txn by prefix
				},
				FailDeleteKeys: map[string]bool{
					"p1/1/100/1000/2025-06-12": true, // fail to delete a holding
				},
			})
		})
		stateCtx := Context{Context: ctx, State: state}

		result := IngestCnctRefreshes(stateCtx, "p1", []*yodlee.DataExtractsProviderAccount{
			{
				IsDeleted: new(true),
				ID:        10, // contains account 100 and holding 1000 in seeded data.
			},
		})

		want := []DeleteResult{
			{Bucket: infra.LocalTxnBucket, Prefix: "p1/1/100"},
			{Bucket: infra.LocalHoldBucket, Keys: []string{"p1/1/100/1000/2025-06-12"}},
		}
		testutil.Equal(t, want, result.DeleteErrors, deleteResultOpts...)
	})

	t.Run("AcctRefresh", func(t *testing.T) {
		state := setupIngestionTest(t, func(state *State) {
			state.S3Client = fakes.NewBadS3Client(state.S3Client, fakes.BadS3Config{
				FailListPrefix: map[infra.Bucket]string{
					infra.LocalTxnBucket: "p1/1/100", // fail to list txn by prefix
				},
				FailDeleteKeys: map[string]bool{
					"p1/1/10/100/2025-06-12": true, // fail to delete an acct
				},
			})
		})
		stateCtx := Context{Context: ctx, State: state}

		result := IngestAcctsRefreshes(stateCtx, "p1", []*yodlee.DataExtractsAccount{
			{
				IsDeleted:         new(true),
				ProviderAccountID: 10,
				ID:                100,
			},
		})

		want := []DeleteResult{
			{Bucket: infra.LocalTxnBucket, Prefix: "p1/1/100"},
			{Bucket: infra.LocalAcctBucket, Keys: []string{"p1/1/10/100/2025-06-12"}},
		}
		testutil.Equal(t, want, result.DeleteErrors, deleteResultOpts...)
	})
}

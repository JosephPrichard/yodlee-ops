package svc

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
	"yodleeops/testutil/fakes"

	"yodleeops/infra"
	openapi "yodleeops/openapi/sources"
	"yodleeops/testutil"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-faster/jx"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const TestAuthorizationToken = "Bearer <TOKEN>"

func TestStreamFiObjectLogs(t *testing.T) {
	state := &State{
		FiMessageBroadcaster: &FiMessageBroadcaster{},
		KafkaConfig:          testutil.TestKafkaConfig,
	}

	testServer := httptest.NewServer(MakeServeMux(state))
	defer testServer.Close()

	// optimistic timeout in case of a deadlock.
	ctx, cancel := context.WithTimeout(t.Context(), 1*time.Second)
	defer cancel()

	query := fmt.Sprintf("%s/events/taillog?profileIDs=profile1,profile2,profile3&subjects=%s,%s", testServer.URL+ApiUrl, openapi.FiSubjectHoldings, openapi.FiSubjectTransactions)
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, query, nil)
	require.NoError(t, err)
	r.Header.Set("Authorization", TestAuthorizationToken)

	resp, err := http.DefaultClient.Do(r)
	require.NoError(t, err)
	defer resp.Body.Close()

	go func() {
		state.FiMessageBroadcaster.Broadcast("profile1", testutil.HoldRefreshTopic, "event1")
		state.FiMessageBroadcaster.Broadcast("profile2", testutil.HoldResponseTopic, "event2")
		state.FiMessageBroadcaster.Broadcast("profile3", testutil.TxnRefreshTopic, "event3")
		state.FiMessageBroadcaster.Broadcast("profile1", testutil.TxnResponseTopic, "event4")
		state.FiMessageBroadcaster.Broadcast("profile4", testutil.CnctRefreshTopic, "event5")
	}()

	wantEvents := []string{
		fmt.Sprintf("event: %s\ndata: %s\n", "meta", "init"),
		fmt.Sprintf("event: %s\ndata: %s\n", "log", "event1"),
		fmt.Sprintf("event: %s\ndata: %s\n", "log", "event2"),
		fmt.Sprintf("event: %s\ndata: %s\n", "log", "event3"),
		fmt.Sprintf("event: %s\ndata: %s\n", "log", "event4"),
	}
	assert.Equal(t, wantEvents, scanEvents(resp, len(wantEvents)))
}

var errorRespCmpOpts = []cmp.Option{cmpopts.IgnoreFields(openapi.ErrorResp{}, "ErrorDesc")}
var opsGenericsCmpOpts = []cmp.Option{
	cmpopts.IgnoreFields(openapi.OpsFiMetadata{}, "LastModified"),
	cmpopts.IgnoreFields(openapi.ListFiMetadataResponse{}, "Cursor"),
}

var apiTestBucketMembers = []testutil.BucketMember{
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

func TestHandleListFiMessages(t *testing.T) {
	s3Client := testutil.NewVirtualS3Client(t, apiTestBucketMembers)
	badS3Client := fakes.NewBadS3Client(s3Client, fakes.BadS3Config{
		FailListPrefix: map[infra.Bucket]string{
			s3Client.AcctBucket: "p1/1/10",
			s3Client.CnctBucket: "p1",
		},
	})

	goodState := &State{S3Client: s3Client}
	goodState.S3Client.PaginationLen = aws.Int32(1) // testing ListObjectsV2 pagination.

	badState := &State{S3Client: badS3Client}

	for _, test := range []struct {
		state          *State
		name           string
		url            string
		wantOpsGeneric openapi.ListFiMetadataResponse
		wantErrorResp  openapi.ErrorResp
		wantStatusCode int
	}{
		{
			state: goodState,
			name:  "selecting without cursor",
			url:   fmt.Sprintf("prefix?prefix=%s&subject=%s", url.QueryEscape("p1/1/10"), string(openapi.FiSubjectAccounts)),
			wantOpsGeneric: openapi.ListFiMetadataResponse{OpsFiMetadata: []openapi.OpsFiMetadata{
				{
					Subject:           "accounts",
					Key:               "p1/1/10/100/2025-06-12",
					LastModified:      time.Date(2026, 2, 26, 4, 7, 44, 0, time.UTC),
					ProfileID:         "p1",
					ProviderAccountID: "1",
					PartyIDTypeCd:     "10",
					AccountID:         "100",
					LastUpdated:       time.Date(2025, 6, 12, 0, 0, 0, 0, time.UTC),
				},
			}},
			wantStatusCode: http.StatusOK,
		},
		{
			state: badState,
			name:  "failed to list fi metadata by prefix",
			url:   fmt.Sprintf("prefix?prefix=%s&subject=%s", url.QueryEscape("p1/1/10"), string(openapi.FiSubjectAccounts)),
			wantErrorResp: openapi.ErrorResp{
				ErrorCode: openapi.ErrorCodeFATALERROR,
			},
			wantStatusCode: http.StatusInternalServerError,
		},
		{
			state: goodState,
			name:  "selecting without cursor",
			url:   fmt.Sprintf("profiles?profileIDs=%s&subject=%s&cursor=", url.QueryEscape("p1,p2"), string(openapi.FiSubjectAccounts)),
			wantOpsGeneric: openapi.ListFiMetadataResponse{OpsFiMetadata: []openapi.OpsFiMetadata{
				{
					Subject:           openapi.FiSubjectAccounts,
					Key:               "p2/1/20/200/2025-06-14",
					ProfileID:         "p2",
					ProviderAccountID: "1",
					PartyIDTypeCd:     "20",
					AccountID:         "200",
					LastUpdated:       time.Date(2025, 6, 14, 0, 0, 0, 0, time.UTC),
				},
				{
					Subject:           openapi.FiSubjectAccounts,
					Key:               "p1/1/10/100/2025-06-12",
					ProfileID:         "p1",
					ProviderAccountID: "1",
					PartyIDTypeCd:     "10",
					AccountID:         "100",
					LastUpdated:       time.Date(2025, 6, 12, 0, 0, 0, 0, time.UTC),
				},
			}},
			wantStatusCode: http.StatusOK,
		},
		{
			state: goodState,
			name:  "prefix length != cursor length",
			url:   fmt.Sprintf("profiles?profileIDs=%s&subject=%s&cursor=cursor1", url.QueryEscape("p1,p2"), string(openapi.FiSubjectAccounts)),
			wantErrorResp: openapi.ErrorResp{
				ErrorCode: openapi.ErrorCodePROFILEIDCURSORLENGTH,
			},
			wantStatusCode: http.StatusBadRequest,
		},
		{
			state: badState,
			name:  "failed to list fi metadata by profile",
			url:   fmt.Sprintf("profiles?profileIDs=%s&subject=%s&cursor=", url.QueryEscape("p1,p2"), string(openapi.FiSubjectConnections)),
			wantErrorResp: openapi.ErrorResp{
				ErrorCode: openapi.ErrorCodeFATALERROR,
			},
			wantStatusCode: http.StatusInternalServerError,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			endpoint := fmt.Sprintf("%s/fimetadata/%s", ApiUrl, test.url)
			request := httptest.NewRequest(http.MethodGet, endpoint, nil)
			request.Header.Set("Authorization", TestAuthorizationToken)
			w := httptest.NewRecorder()

			handler := MakeServeMux(test.state)
			handler.ServeHTTP(w, request)

			assert.Equal(t, test.wantStatusCode, w.Code)
			if test.wantStatusCode == http.StatusOK {
				testutil.AssertRespBody(t, test.wantOpsGeneric, w, opsGenericsCmpOpts...)
			} else {
				testutil.AssertRespBody(t, test.wantErrorResp, w, errorRespCmpOpts...)
			}
		})
	}
}

func TestHandleListFiMessages_Pagination(t *testing.T) {
	s3Client := testutil.NewVirtualS3Client(t, apiTestBucketMembers)

	state := &State{S3Client: s3Client}
	state.S3Client.PaginationLen = aws.Int32(1) // testing ListObjectsV2 pagination.

	const MaxPages = 10 // hard cap to prevent infinite loops for logic errors.
	cursor := ""

	var statuses []int
	var responses []openapi.ListFiMetadataResponse

	for range MaxPages {
		endpoint := fmt.Sprintf("%s/fimetadata/profiles?profileIDs=p1,p2&cursor=%s&subject=accounts", ApiUrl, url.QueryEscape(cursor))
		r := httptest.NewRequest(http.MethodGet, endpoint, nil)
		r.Header.Set("Authorization", TestAuthorizationToken)
		w := httptest.NewRecorder()

		handler := MakeServeMux(state)
		handler.ServeHTTP(w, r)

		listFiMetadataResponse := testutil.GetRespBody[openapi.ListFiMetadataResponse](t, w)

		statuses = append(statuses, w.Code)
		responses = append(responses, listFiMetadataResponse)

		cursor = listFiMetadataResponse.Cursor
		if cursor == "" {
			// endpoint returns an empty string when there are no more pages to read.
			break
		}
	}

	// assert: only 2 pages, and each page has the data we expect.
	wantOpsGenerics := []openapi.ListFiMetadataResponse{
		{OpsFiMetadata: []openapi.OpsFiMetadata{
			{
				Subject:           openapi.FiSubjectAccounts,
				Key:               "p2/1/20/200/2025-06-14",
				ProfileID:         "p2",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "20",
				AccountID:         "200",
				LastUpdated:       time.Date(2025, 6, 14, 0, 0, 0, 0, time.UTC),
			},
			{
				Subject:           openapi.FiSubjectAccounts,
				Key:               "p1/1/10/100/2025-06-12",
				ProfileID:         "p1",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "10",
				AccountID:         "100",
				LastUpdated:       time.Date(2025, 6, 12, 0, 0, 0, 0, time.UTC),
			},
		}},
		{OpsFiMetadata: []openapi.OpsFiMetadata{
			{
				Subject:           openapi.FiSubjectAccounts,
				Key:               "p2/1/30/400/2025-06-15",
				ProfileID:         "p2",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "30",
				AccountID:         "400",
				LastUpdated:       time.Date(2025, 6, 15, 0, 0, 0, 0, time.UTC),
			},
			{
				Subject:           openapi.FiSubjectAccounts,
				Key:               "p1/1/10/100/2025-06-13",
				ProfileID:         "p1",
				ProviderAccountID: "1",
				PartyIDTypeCd:     "10",
				AccountID:         "100",
				LastUpdated:       time.Date(2025, 6, 13, 0, 0, 0, 0, time.UTC),
			},
		}},
	}

	assert.Equal(t, []int{http.StatusOK, http.StatusOK}, statuses)
	testutil.Equal(t, wantOpsGenerics, responses, opsGenericsCmpOpts...)
}

func TestHandleGetFiObject(t *testing.T) {
	testKey := "p1/1/100/3000/2025-06-12T00:14:37Z"
	testBody := `{"profileId": "p1", "timestamp": "2025-06-12T00:15:00Z", "originTopic": "txn-responses", "data": {"key": "value" }}`

	s3Client := testutil.NewVirtualS3Client(t, apiTestBucketMembers)
	badS3Client := fakes.NewBadS3Client(s3Client, fakes.BadS3Config{
		FailGetKey: testKey,
	})

	goodState := &State{S3Client: s3Client}
	badState := &State{S3Client: badS3Client}

	_, err := s3Client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: s3Client.TxnBucket.StringPtr(),
		Key:    aws.String(testKey),
		Body:   bytes.NewReader(MustGzipString(t, testBody)),
	})
	require.NoError(t, err)

	for _, test := range []struct {
		state          *State
		name           string
		key            string
		subject        string
		wantOpsGeneric openapi.FiObject
		wantErrorResp  openapi.ErrorResp
		wantStatusCode int
	}{
		{
			state:   goodState,
			name:    "valid key",
			key:     testKey,
			subject: string(openapi.FiSubjectTransactions),
			wantOpsGeneric: openapi.FiObject{
				ProfileId:   "p1",
				Timestamp:   time.Date(2025, 6, 12, 0, 15, 00, 0, time.UTC),
				OriginTopic: "txn-responses",
				Data:        map[string]jx.Raw{"key": jx.Raw("\"value\"")},
			},
			wantStatusCode: http.StatusOK,
		},
		{
			state:          goodState,
			name:           "invalid key",
			key:            "p1/invalid-key",
			subject:        string(openapi.FiSubjectTransactions),
			wantErrorResp:  openapi.ErrorResp{ErrorCode: openapi.ErrorCodeKEYNOTFOUND},
			wantStatusCode: http.StatusNotFound,
		},
		{
			state:          badState,
			name:           "failed to get fi object",
			key:            testKey,
			subject:        string(openapi.FiSubjectTransactions),
			wantErrorResp:  openapi.ErrorResp{ErrorCode: openapi.ErrorCodeFATALERROR},
			wantStatusCode: http.StatusInternalServerError,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			endpoint := fmt.Sprintf("%s/fiobject?key=%s&subject=%s", ApiUrl, url.QueryEscape(test.key), url.QueryEscape(test.subject))
			r := httptest.NewRequest(http.MethodGet, endpoint, nil)
			r.Header.Set("Authorization", TestAuthorizationToken)
			w := httptest.NewRecorder()

			handler := MakeServeMux(test.state)
			handler.ServeHTTP(w, r)

			assert.Equal(t, test.wantStatusCode, w.Code)
			if test.wantStatusCode == http.StatusOK {
				testutil.AssertRespBody(t, test.wantOpsGeneric, w)
			} else {
				testutil.AssertRespBody(t, test.wantErrorResp, w, errorRespCmpOpts...)
			}
		})
	}
}

func scanEvents(resp *http.Response, wantEvents int) []string {
	var events []string
	if wantEvents == 0 {
		return events
	}

	event := ""
	count := 0

	scan := bufio.NewScanner(resp.Body)
	for scan.Scan() {
		line := scan.Text()
		if line == "" {
			continue
		}
		if event == "" {
			event = line + "\n"
		} else {
			event += line + "\n"
			events = append(events, event)
			count++
			event = ""
		}
		if count >= wantEvents {
			break
		}
	}

	return events
}

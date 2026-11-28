package svc

import (
	"bytes"
	"fmt"
	"log/slog"
	"sync"
	"time"
	"yodleeops/external/yodlee"
	"yodleeops/infra"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type PutResult[YodleeInput any] struct {
	Key   string
	Input YodleeInput
	Err   error
}

type PutCnctResult = PutResult[OpsProviderAccount]
type PutAcctResult = PutResult[OpsAccount]
type PutHoldResult = PutResult[OpsHolding]
type PutTxnResult = PutResult[OpsTransaction]

func IngestCnctResponses(ctx Context, profileId string, response *yodlee.ProviderAccountResponse) []PutCnctResult {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsProviderAccount]

	for _, cnct := range response.ProviderAccount {
		if cnct == nil {
			continue
		}
		key := CnctKey{
			ProfileId: profileId,
			CnctID:    cnct.ID,
			UpdtTs:    cnct.LastUpdated,
		}
		cnct := OpsProviderAccount{
			Data:         cnct,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.CnctResponseTopic},
		}
		putList = append(putList, PutInput[OpsProviderAccount]{Key: key.String(), Input: cnct})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.CnctBucket, putList)

	slog.InfoContext(ctx, "finished ingest cnct responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

func IngestAcctResponses(ctx Context, profileId string, response *yodlee.AccountResponse) []PutAcctResult {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsAccount]

	for _, acct := range response.Account {
		if acct == nil {
			continue
		}
		key := AcctKey{
			ProfileId: profileId,
			CnctID:    acct.ProviderAccountID,
			AcctID:    acct.ID,
			UpdtTs:    acct.LastUpdated,
		}
		acct := OpsAccount{
			Data:         acct,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.AcctResponseTopic},
		}
		putList = append(putList, PutInput[OpsAccount]{Key: key.String(), Input: acct})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.AcctBucket, putList)

	slog.InfoContext(ctx, "finished ingest acct responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

func IngestHoldResponses(ctx Context, profileId string, response *yodlee.HoldingResponse) []PutHoldResult {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsHolding]

	for _, hold := range response.Holding {
		if hold == nil {
			continue
		}
		key := HoldKey{
			ProfileId: profileId,
			AcctID:    hold.AccountID,
			HoldID:    hold.ID,
			UpdtTs:    hold.LastUpdated,
		}
		hold := OpsHolding{
			Data:         hold,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.HoldResponseTopic},
		}
		putList = append(putList, PutInput[OpsHolding]{Key: key.String(), Input: hold})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.HoldBucket, putList)

	slog.InfoContext(ctx, "finished ingest hold responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

func IngestTxnResponses(ctx Context, profileId string, response *yodlee.TransactionResponse) []PutTxnResult {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsTransaction]

	for _, txn := range response.Transaction {
		if txn == nil {
			continue
		}
		key := TxnKey{
			ProfileId: profileId,
			AcctID:    txn.AccountID,
			TxnID:     txn.ID,
			TxnDt:     txn.Date,
		}
		txn := OpsTransaction{
			Data:         txn,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.TxnResponseTopic},
		}
		putList = append(putList, PutInput[OpsTransaction]{Key: key.String(), Input: txn})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.TxnBucket, putList)

	slog.InfoContext(ctx, "finished ingest txn responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

type RefreshResult[Input any] struct {
	PutResults   []PutResult[Input]
	DeleteErrors []DeleteResult
}

type CnctRefreshResult = RefreshResult[OpsProviderAccountRefresh]
type AcctRefreshResult = RefreshResult[OpsAccountRefresh]
type HoldRefreshResult = RefreshResult[OpsHoldingRefresh]
type TxnRefreshResult = RefreshResult[OpsTransactionRefresh]

func IngestCnctRefreshes(ctx Context, profileId string, cncts []*yodlee.DataExtractsProviderAccount) CnctRefreshResult {
	start := time.Now()

	var putList []PutInput[OpsProviderAccountRefresh]
	var removeCnctKeys []CnctKey

	for i := range cncts {
		cnct := cncts[i]
		if cnct == nil {
			continue
		}

		key := CnctKey{
			ProfileId: profileId,
			CnctID:    cnct.ID,
			UpdtTs:    cnct.LastUpdated,
		}
		if cnct.IsDeleted != nil && *cnct.IsDeleted {
			removeCnctKeys = append(removeCnctKeys, key)
		} else {
			cnct := OpsProviderAccountRefresh{
				Data:         cnct,
				OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.CnctRefreshTopic},
			}
			putList = append(putList, PutInput[OpsProviderAccountRefresh]{Key: key.String(), Input: cnct})
		}
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.CnctBucket, putList)
	deleteErrs := DeleteCncts(ctx, removeCnctKeys)

	slog.InfoContext(ctx, "finished ingest cnct refreshes", "elapsed", time.Since(start).String())

	return CnctRefreshResult{PutResults: joinPuts(), DeleteErrors: deleteErrs}
}

func IngestAcctsRefreshes(ctx Context, profileId string, accts []*yodlee.DataExtractsAccount) AcctRefreshResult {
	start := time.Now()

	var putList []PutInput[OpsAccountRefresh]
	var removeAcctKeys []AcctKey

	for i := range accts {
		acct := accts[i]
		if acct == nil {
			continue
		}

		key := AcctKey{
			ProfileId: profileId,
			CnctID:    acct.ProviderAccountID,
			AcctID:    acct.ID,
			UpdtTs:    acct.LastUpdated,
		}
		if acct.IsDeleted != nil && *acct.IsDeleted {
			removeAcctKeys = append(removeAcctKeys, key)
		} else {
			acct := OpsAccountRefresh{
				Data:         acct,
				OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.AcctRefreshTopic},
			}
			putList = append(putList, PutInput[OpsAccountRefresh]{Key: key.String(), Input: acct})
		}
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.AcctBucket, putList)
	deleteErrs := DeleteAccts(ctx, removeAcctKeys)

	slog.InfoContext(ctx, "finished ingest accts refreshes", "elapsed", time.Since(start).String())

	return AcctRefreshResult{PutResults: joinPuts(), DeleteErrors: deleteErrs}
}

func IngestHoldRefreshes(ctx Context, profileId string, holds []*yodlee.DataExtractsHolding) HoldRefreshResult {
	start := time.Now()

	var putList []PutInput[OpsHoldingRefresh]

	for i := range holds {
		h := holds[i]
		if h == nil {
			continue
		}

		key := HoldKey{
			ProfileId: profileId,
			AcctID:    h.AccountID,
			HoldID:    h.ID,
			UpdtTs:    h.LastUpdated,
		}
		hold := OpsHoldingRefresh{
			Data:         h,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.HoldRefreshTopic},
		}
		putList = append(putList, PutInput[OpsHoldingRefresh]{Key: key.String(), Input: hold})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.HoldBucket, putList)

	slog.InfoContext(ctx, "finished ingest hold refreshes", "elapsed", time.Since(start).String())

	return HoldRefreshResult{PutResults: joinPuts()}
}

func IngestTxnRefreshes(ctx Context, profileId string, txns []*yodlee.DataExtractsTransaction) TxnRefreshResult {
	start := time.Now()

	var putList []PutInput[OpsTransactionRefresh]
	txnPrefixes := make(map[Prefix]bool)

	for i := range txns {
		txn := txns[i]
		if txn == nil {
			continue
		}

		if txn.IsDeleted != nil && *txn.IsDeleted {
			prefix := AcctChildPrefix{
				ProfileId: profileId,
				AcctID:    txn.AccountID,
				ChildID:   txn.ID,
			}
			txnPrefixes[Prefix{Value: prefix.String(), Bucket: ctx.S3Client.TxnBucket}] = true
		} else {
			key := TxnKey{
				ProfileId: profileId,
				AcctID:    txn.AccountID,
				TxnID:     txn.ID,
				TxnDt:     txn.Date,
			}
			txn := OpsTransactionRefresh{
				Data:         txn,
				OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: infra.TxnRefreshTopic},
			}
			putList = append(putList, PutInput[OpsTransactionRefresh]{Key: key.String(), Input: txn})
		}
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.TxnBucket, putList)
	deleteErrs := DeletePrefixes(ctx, txnPrefixes)

	slog.InfoContext(ctx, "finished ingest txn refreshes", "elapsed", time.Since(start).String())

	return TxnRefreshResult{PutResults: joinPuts(), DeleteErrors: deleteErrs}
}

func IngestDeleteRetries(ctx Context, deleteRetries []DeleteRetry) []DeleteResult {
	slog.InfoContext(ctx, "begin ingest delete retries", "deleteRetries", deleteRetries)

	deletes := makeDeleteSupervisor(ctx)

	prefixes := make(map[Prefix]bool)

	for _, d := range deleteRetries {
		switch d.Kind {
		case ListKind:
			prefixes[Prefix{Bucket: d.Bucket, Value: d.Prefix}] = true
		case DeleteKind:
			objectIDs := make([]string, 0, len(d.Keys))
			for _, key := range d.Keys {
				objectIDs = append(objectIDs, key)
			}
			deletes.deleteIDs(d.Bucket, objectIDs)
		}
	}

	// fmt.Sprintf is required to format the map properly for logs
	slog.InfoContext(ctx, "deleting prefixes for delete retries", "prefixes", fmt.Sprintf("%+v", prefixes))

	for prefix := range prefixes {
		deletes.DeleteList(prefix.Bucket, ListObjectsByPrefix(ctx, prefix.Bucket, prefix.Value))
	}

	return deletes.wait()
}

type PutInput[YodleeInput any] struct {
	Key   string
	Input YodleeInput
}

func (o PutInput[T]) String() string {
	return o.Key
}

// PutObjects uploads objects to a given Bucket async and returns any failed uploads when the task is joined
func PutObjects[Input any](ctx Context, bucket infra.Bucket, inputObjects []PutInput[Input]) func() []PutResult[Input] {
	results := make([]PutResult[Input], len(inputObjects))

	var wg sync.WaitGroup

	for i, object := range inputObjects {
		body, ok := EncodeGzipJSON(ctx, object.Input)
		if !ok {
			continue
		}
		wg.Go(func() {
			_, err := ctx.S3Client.PutObject(ctx, &s3.PutObjectInput{
				Bucket: bucket.StringPtr(),
				Key:    aws.String(object.Key),
				Body:   bytes.NewReader(body),
			})
			if err != nil {
				slog.ErrorContext(ctx, "failed to upload object to s3", "Key", object.Key, "bucket", bucket, "err", err)
			} else {
				slog.InfoContext(ctx, "uploaded object to s3", "bucket", bucket, "key", object.Key, "bytes", len(body))
			}

			results[i] = PutResult[Input]{Key: object.Key, Input: object.Input, Err: err}
		})
	}

	return func() []PutResult[Input] {
		wg.Wait()

		var putCount int64
		var errs []PutResult[Input]
		for _, result := range results {
			if result.Err != nil {
				errs = append(errs, result)
			} else {
				putCount++
			}
		}

		if len(errs) == 0 {
			slog.InfoContext(ctx, "finished put objects call", "count", putCount)
		} else {
			slog.ErrorContext(ctx, "finished put objects call", "errs", errs)
		}
		return results
	}
}

type ListAcctsWaitGroup struct {
	context  Context
	internal sync.WaitGroup
	table    map[string]bool
	lock     sync.Mutex
}

func makeListAcctsSupervisor(ctx Context) ListAcctsWaitGroup {
	return ListAcctsWaitGroup{context: ctx, table: make(map[string]bool)}
}

func (wg *ListAcctsWaitGroup) InterceptListedPrefixes(listIDsChan chan ListResult) chan ListResult {
	pipeIDsChan := make(chan ListResult)
	wg.internal.Go(func() {
		defer close(pipeIDsChan) // nothing more to pipe once there is nothing more to receive.

		for listResult := range listIDsChan {
			for _, acctObjectID := range listResult.Keys {
				acctKey, err := ParseAcctKey(acctObjectID)
				if err != nil {
					slog.ErrorContext(wg.context, "failed to parse acct Key from s3 object key", "acctKeyStr", acctObjectID, "err", err)
					continue
				}
				acctPrefixStr := AcctMemberPrefix{ProfileId: acctKey.ProfileId, AcctID: acctKey.AcctID}.String()

				wg.lock.Lock()
				wg.table[acctPrefixStr] = true
				wg.lock.Unlock()
			}
			// always pipeline regardless of the list acct is an error or not. (we handle errors later)
			pipeIDsChan <- listResult
		}
	})
	return pipeIDsChan
}

func (wg *ListAcctsWaitGroup) Wait() map[string]bool {
	wg.internal.Wait()
	slog.InfoContext(wg.context, "finished list accts wait group", "acctPrefixTable", wg.table)
	return wg.table
}

// DeletesWaitGroup is a block of state to control the goroutines executing concurrent delete jobs
// it stores errors any deletes run into (protected with a lock) and a wait group for coordinating job execution
type DeletesWaitGroup struct {
	context    Context
	internal   sync.WaitGroup
	deleteErrs []DeleteResult
	lock       sync.Mutex
}

func makeDeleteSupervisor(ctx Context) DeletesWaitGroup {
	return DeletesWaitGroup{context: ctx}
}

func (wg *DeletesWaitGroup) AddResult(deleteResult DeleteResult) {
	if deleteResult.Err == nil {
		return
	}
	wg.lock.Lock()
	wg.deleteErrs = append(wg.deleteErrs, deleteResult)
	wg.lock.Unlock()
}

func (wg *DeletesWaitGroup) DeleteList(bucket infra.Bucket, listIDsChan chan ListResult) {
	wg.internal.Go(func() {
		for listResult := range listIDsChan {
			slog.InfoContext(wg.context, "deleting listed ids", "bucket", bucket, "listResult", listResult)

			var deleteResult DeleteResult

			if listResult.Err != nil {
				deleteResult = DeleteResult{Bucket: listResult.Bucket, Prefix: listResult.Prefix, Err: listResult.Err}
			} else {
				deleteResult = DeleteObjects(wg.context, bucket, listResult.Keys)
			}

			wg.AddResult(deleteResult)
		}
	})
}

func (wg *DeletesWaitGroup) deleteIDs(bucket infra.Bucket, keys []string) {
	wg.internal.Go(func() {
		deleteResult := DeleteObjects(wg.context, bucket, keys)
		wg.AddResult(deleteResult)
	})
}

func (wg *DeletesWaitGroup) wait() []DeleteResult {
	wg.internal.Wait()
	if len(wg.deleteErrs) == 0 {
		slog.InfoContext(wg.context, "finished delete objects supervisor")
	} else {
		slog.ErrorContext(wg.context, "finished delete objects supervisor", "errs", wg.deleteErrs)
	}
	return wg.deleteErrs
}

// DeleteCncts deletes all records with the following account keys from all parts of s3.
// blocks until all goroutines are complete, while logs any failed delete calls.
func DeleteCncts(ctx Context, keys []CnctKey) []DeleteResult {
	if len(keys) == 0 {
		return nil
	}

	cnctPrefixes := make(map[string]bool)
	for _, key := range keys {
		prefix := CnctPrefix{ProfileId: key.ProfileId, CnctID: key.CnctID}
		cnctPrefixes[prefix.String()] = true
	}
	slog.InfoContext(ctx, "deleting cncts", "cnctPrefixes", cnctPrefixes)

	deletes := makeDeleteSupervisor(ctx)

	for cnctPrefix := range cnctPrefixes {
		deletes.DeleteList(ctx.S3Client.CnctBucket, ListObjectsByPrefix(ctx, ctx.S3Client.CnctBucket, cnctPrefix))
	}

	// in addition to deleting each cnct by prefix, we need to parse the acctID and create an acctPrefix to delete txns and holdings.
	listAccts := makeListAcctsSupervisor(ctx)

	for cnctPrefix := range cnctPrefixes {
		listIDsChan := ListObjectsByPrefix(ctx, ctx.S3Client.AcctBucket, cnctPrefix)
		deleteIDsChan := listAccts.InterceptListedPrefixes(listIDsChan)
		deletes.DeleteList(ctx.S3Client.AcctBucket, deleteIDsChan)
	}

	acctsPrefixTable := listAccts.Wait()

	for acctPrefix := range acctsPrefixTable {
		for _, bucket := range []infra.Bucket{
			ctx.S3Client.HoldBucket,
			ctx.S3Client.TxnBucket,
		} {
			deletes.DeleteList(bucket, ListObjectsByPrefix(ctx, bucket, acctPrefix))
		}
	}

	return deletes.wait()
}

// DeleteAccts deletes all records with the following cnct keys from all parts s3.
// blocks until all goroutines are complete, while logs any failed delete calls.
func DeleteAccts(ctx Context, keys []AcctKey) []DeleteResult {
	if len(keys) == 0 {
		return nil
	}

	acctMembPrefixes := make(map[string]bool)
	acctPrefixes := make(map[string]bool)

	for _, key := range keys {
		memPrefix := AcctMemberPrefix{ProfileId: key.ProfileId, AcctID: key.AcctID}
		prefix := AcctPrefix{ProfileId: key.ProfileId, CnctID: key.CnctID, AcctID: key.AcctID}

		acctMembPrefixes[memPrefix.String()] = true
		acctPrefixes[prefix.String()] = true
	}

	slog.InfoContext(ctx, "deleting accts", "acctMembPrefixes", acctMembPrefixes, "acctPrefixes", acctPrefixes)

	deletes := makeDeleteSupervisor(ctx)

	for acctMemPrefix := range acctMembPrefixes {
		for _, bucket := range []infra.Bucket{
			ctx.S3Client.HoldBucket,
			ctx.S3Client.TxnBucket,
		} {
			deletes.DeleteList(bucket, ListObjectsByPrefix(ctx, bucket, acctMemPrefix))
		}
	}
	for acctPrefix := range acctPrefixes {
		deletes.DeleteList(ctx.S3Client.AcctBucket, ListObjectsByPrefix(ctx, ctx.S3Client.AcctBucket, acctPrefix))
	}

	return deletes.wait()
}

type Prefix struct {
	Bucket infra.Bucket `json:"bucket"`
	Value  string       `json:"value"`
}

func (p Prefix) String() string {
	return string(p.Bucket) + ":" + p.Value
}

// DeletePrefixes generically deletes pairs of prefixes in one shot.
func DeletePrefixes(ctx Context, prefixes map[Prefix]bool) []DeleteResult {
	if len(prefixes) == 0 {
		return nil
	}

	slog.InfoContext(ctx, "deleting objects by prefixes", "prefixes", prefixes)

	deletes := makeDeleteSupervisor(ctx)

	for prefix := range prefixes {
		deletes.DeleteList(prefix.Bucket, ListObjectsByPrefix(ctx, prefix.Bucket, prefix.Value))
	}

	return deletes.wait()
}

type ListResult struct {
	Bucket infra.Bucket
	Prefix string
	Keys   []string
	Err    error
}

// ListObjectsByPrefix lists all object keys for a certain prefix in a Bucket and streams each page of data through a channel as they come.
// aws s3 API does not support multiple buckets/prefixes per call, so each Bucket prefix needs its own api call.
func ListObjectsByPrefix(ctx Context, bucket infra.Bucket, prefix string) chan ListResult {
	resultsChan := make(chan ListResult)

	// paginate through all objects under the given prefix for a Bucket and send each page to the channel. closes when all pages have been walked
	go func() {
		defer close(resultsChan)

		paginator := s3.NewListObjectsV2Paginator(ctx.S3Client, &s3.ListObjectsV2Input{
			Bucket:  bucket.StringPtr(),
			Prefix:  aws.String(prefix),
			MaxKeys: ctx.S3Client.PaginationLen,
		})
		page := 0

		slog.InfoContext(ctx, "begin list objects by prefix pagination", "bucket", bucket, "prefix", prefix)

		for paginator.HasMorePages() {
			page++
			listObjects, err := paginator.NextPage(ctx)
			if err != nil {
				slog.ErrorContext(ctx, "failed to list objects from s3", "bucket", bucket, "prefix", prefix, "page", page, "err", err)
				resultsChan <- ListResult{Bucket: bucket, Prefix: prefix, Err: err}
				return
			}

			if len(listObjects.Contents) == 0 {
				slog.WarnContext(ctx, "no objects found for prefix", "bucket", bucket, "prefix", prefix, "page", page)
				continue
			}

			keys := make([]string, 0, len(listObjects.Contents))
			for _, obj := range listObjects.Contents {
				if obj.Key == nil {
					continue
				}
				keys = append(keys, *obj.Key)
			}

			slog.InfoContext(ctx, "list objects", "bucket", bucket, "prefix", prefix, "page", page, "objectCount", len(listObjects.Contents), "objects", keys)
			resultsChan <- ListResult{Bucket: bucket, Prefix: prefix, Keys: keys}
		}

		slog.InfoContext(ctx, "finished list objects by prefix pagination", "bucket", bucket, "prefix", prefix, "totalPages", page)
	}()

	return resultsChan
}

type DeleteResult struct {
	Bucket infra.Bucket `json:"bucket"`
	Prefix string       `json:"prefix"`
	Keys   []string     `json:"keys"`
	Err    error        `json:"err"`
}

func DeleteObjects(ctx Context, bucket infra.Bucket, keys []string) DeleteResult {
	objectIDs := make([]s3types.ObjectIdentifier, 0, len(keys))
	for _, key := range keys {
		objectIDs = append(objectIDs, s3types.ObjectIdentifier{Key: aws.String(key)})
	}

	_, err := ctx.S3Client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: bucket.StringPtr(),
		Delete: &s3types.Delete{Objects: objectIDs},
	})
	if err != nil {
		slog.ErrorContext(ctx, "failed to delete objects from s3", "bucket", bucket, "keys", keys, "err", err)
	} else {
		slog.InfoContext(ctx, "deleted objects from s3", "bucket", bucket, "keys", keys)
	}

	return DeleteResult{Keys: keys, Bucket: bucket, Err: err}
}

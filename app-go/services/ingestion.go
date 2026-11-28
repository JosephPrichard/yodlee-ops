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

func IngestCnctResponses(ctx Context, profileId string, response *yodlee.ProviderAccountResponse) []PutResult[OpsProviderAccount] {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsProviderAccount]

	for _, cnct := range response.ProviderAccount {
		if cnct == nil {
			continue
		}
		key := CnctKey{ProfileId: profileId, CnctID: cnct.ID, UpdtTs: cnct.LastUpdated}
		cnct := OpsProviderAccount{
			Data:         cnct,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.CnctResponseTopic.Name},
		}
		putList = append(putList, PutInput[OpsProviderAccount]{Key: key.String(), Input: cnct})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.CnctBucket, putList)

	slog.InfoContext(ctx, "finished ingest cnct responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

func IngestAcctResponses(ctx Context, profileId string, response *yodlee.AccountResponse) []PutResult[OpsAccount] {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsAccount]

	for _, acct := range response.Account {
		if acct == nil {
			continue
		}
		key := AcctKey{ProfileId: profileId, CnctID: acct.ProviderAccountID, AcctID: acct.ID, UpdtTs: acct.LastUpdated}
		acct := OpsAccount{
			Data:         acct,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.AcctResponseTopic.Name},
		}
		putList = append(putList, PutInput[OpsAccount]{Key: key.String(), Input: acct})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.AcctBucket, putList)

	slog.InfoContext(ctx, "finished ingest acct responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

func IngestHoldResponses(ctx Context, profileId string, response *yodlee.HoldingResponse) []PutResult[OpsHolding] {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsHolding]

	for _, hold := range response.Holding {
		if hold == nil {
			continue
		}
		key := HoldKey{ProfileId: profileId, AcctID: hold.AccountID, HoldID: hold.ID, UpdtTs: hold.LastUpdated}
		hold := OpsHolding{
			Data:         hold,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.HoldResponseTopic.Name},
		}
		putList = append(putList, PutInput[OpsHolding]{Key: key.String(), Input: hold})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.HoldBucket, putList)

	slog.InfoContext(ctx, "finished ingest hold responses", "elapsed", time.Since(start).String())
	return joinPuts()
}

func IngestTxnResponses(ctx Context, profileId string, response *yodlee.TransactionResponse) []PutResult[OpsTransaction] {
	if response == nil {
		return nil
	}

	start := time.Now()

	var putList []PutInput[OpsTransaction]

	for _, txn := range response.Transaction {
		if txn == nil {
			continue
		}
		key := TxnKey{ProfileId: profileId, AcctID: txn.AccountID, TxnID: txn.ID, TxnDt: txn.Date}
		txn := OpsTransaction{
			Data:         txn,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.TxnResponseTopic.Name},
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

func IngestCnctRefreshes(ctx Context, profileId string, cncts []*yodlee.DataExtractsProviderAccount) RefreshResult[OpsProviderAccountRefresh] {
	start := time.Now()

	var putList []PutInput[OpsProviderAccountRefresh]
	var removeCnctKeys []CnctKey

	for i := range cncts {
		cnct := cncts[i]
		if cnct == nil {
			continue
		}
		key := CnctKey{ProfileId: profileId, CnctID: cnct.ID, UpdtTs: cnct.LastUpdated}
		if cnct.IsDeleted != nil && *cnct.IsDeleted {
			removeCnctKeys = append(removeCnctKeys, key)
		} else {
			cnct := OpsProviderAccountRefresh{
				Data:         cnct,
				OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.CnctRefreshTopic.Name},
			}
			putList = append(putList, PutInput[OpsProviderAccountRefresh]{Key: key.String(), Input: cnct})
		}
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.CnctBucket, putList)
	deleteErrs := DeleteCncts(ctx, removeCnctKeys)

	slog.InfoContext(ctx, "finished ingest cnct refreshes", "elapsed", time.Since(start).String())

	return RefreshResult[OpsProviderAccountRefresh]{PutResults: joinPuts(), DeleteErrors: deleteErrs}
}

func IngestAcctsRefreshes(ctx Context, profileId string, accts []*yodlee.DataExtractsAccount) RefreshResult[OpsAccountRefresh] {
	start := time.Now()

	var putList []PutInput[OpsAccountRefresh]
	var removeAcctKeys []AcctKey

	for i := range accts {
		acct := accts[i]
		if acct == nil {
			continue
		}
		key := AcctKey{ProfileId: profileId, CnctID: acct.ProviderAccountID, AcctID: acct.ID, UpdtTs: acct.LastUpdated}
		if acct.IsDeleted != nil && *acct.IsDeleted {
			removeAcctKeys = append(removeAcctKeys, key)
		} else {
			acct := OpsAccountRefresh{
				Data:         acct,
				OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.AcctRefreshTopic.Name},
			}
			putList = append(putList, PutInput[OpsAccountRefresh]{Key: key.String(), Input: acct})
		}
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.AcctBucket, putList)
	deleteErrs := DeleteAccts(ctx, removeAcctKeys)

	slog.InfoContext(ctx, "finished ingest accts refreshes", "elapsed", time.Since(start).String())

	return RefreshResult[OpsAccountRefresh]{PutResults: joinPuts(), DeleteErrors: deleteErrs}
}

func IngestHoldRefreshes(ctx Context, profileId string, holds []*yodlee.DataExtractsHolding) RefreshResult[OpsHoldingRefresh] {
	start := time.Now()

	var putList []PutInput[OpsHoldingRefresh]

	for i := range holds {
		h := holds[i]
		if h == nil {
			continue
		}
		key := HoldKey{ProfileId: profileId, AcctID: h.AccountID, HoldID: h.ID, UpdtTs: h.LastUpdated}
		hold := OpsHoldingRefresh{
			Data:         h,
			OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.HoldRefreshTopic.Name},
		}
		putList = append(putList, PutInput[OpsHoldingRefresh]{Key: key.String(), Input: hold})
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.HoldBucket, putList)

	slog.InfoContext(ctx, "finished ingest hold refreshes", "elapsed", time.Since(start).String())

	return RefreshResult[OpsHoldingRefresh]{PutResults: joinPuts()}
}

func IngestTxnRefreshes(ctx Context, profileId string, txns []*yodlee.DataExtractsTransaction) RefreshResult[OpsTransactionRefresh] {
	start := time.Now()

	var putList []PutInput[OpsTransactionRefresh]
	txnPrefixes := make(map[Prefix]bool)

	for i := range txns {
		txn := txns[i]
		if txn == nil {
			continue
		}

		if txn.IsDeleted != nil && *txn.IsDeleted {
			prefix := AcctChildPrefix{ProfileId: profileId, AcctID: txn.AccountID, ChildID: txn.ID}
			txnPrefixes[Prefix{Value: prefix.String(), Bucket: ctx.S3Client.TxnBucket}] = true
		} else {
			key := TxnKey{ProfileId: profileId, AcctID: txn.AccountID, TxnID: txn.ID, TxnDt: txn.Date}
			txn := OpsTransactionRefresh{
				Data:         txn,
				OpsFiMessage: OpsFiMessage{ProfileID: profileId, Timestamp: ctx.GetTime(), OriginTopic: ctx.KafkaConfig.TxnRefreshTopic.Name},
			}
			putList = append(putList, PutInput[OpsTransactionRefresh]{Key: key.String(), Input: txn})
		}
	}

	joinPuts := PutObjects(ctx, ctx.S3Client.TxnBucket, putList)
	deleteErrs := DeletePrefixes(ctx, txnPrefixes)

	slog.InfoContext(ctx, "finished ingest txn refreshes", "elapsed", time.Since(start).String())

	return RefreshResult[OpsTransactionRefresh]{PutResults: joinPuts(), DeleteErrors: deleteErrs}
}

func IngestDeleteRetries(ctx Context, deleteRetries []DeleteRetry) []DeleteResult {
	slog.InfoContext(ctx, "begin ingest delete retries", "deleteRetries", deleteRetries)

	deletes := newDeletesGroup(ctx)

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

	return deletes.Wait()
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
	// individual results are stored in the corresponding slot by index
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
				slog.ErrorContext(ctx, "failed to upload object to s3", "key", object.Key, "bucket", bucket, "error", err)
			} else {
				slog.InfoContext(ctx, "uploaded object to s3", "bucket", bucket, "key", object.Key, "bytes", len(body))
			}

			results[i] = PutResult[Input]{Key: object.Key, Input: object.Input, Err: err}
		})
	}

	return func() []PutResult[Input] {
		// wait until all put calls are complete: required to avoid a race condition involving reading results while array is being written to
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
			slog.ErrorContext(ctx, "finished put objects call", "errs", fmt.Sprintf("%+v", errs))
		}
		return results
	}
}

type ListAcctsGroup struct {
	internal sync.WaitGroup
	context  Context
	lock     sync.Mutex
	table    map[string]bool
}

func newListAcctsGroup(ctx Context) ListAcctsGroup {
	return ListAcctsGroup{context: ctx, table: make(map[string]bool)}
}

func (wg *ListAcctsGroup) InterceptListedPrefixes(listIDsChan chan ListResult) chan ListResult {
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

func (wg *ListAcctsGroup) Wait() map[string]bool {
	wg.internal.Wait()
	slog.InfoContext(wg.context, "finished list accts wait group", "acctPrefixTable", wg.table)
	return wg.table
}

// DeletesGroup is a block of state to control the goroutines executing concurrent delete jobs
// it stores errors any deletes run into (protected with a lock) and a wait group for coordinating job execution
type DeletesGroup struct {
	wg         sync.WaitGroup
	context    Context
	lock       sync.Mutex
	deleteErrs []DeleteResult
}

func newDeletesGroup(ctx Context) DeletesGroup {
	return DeletesGroup{context: ctx}
}

func (group *DeletesGroup) AddResult(deleteResult DeleteResult) {
	if deleteResult.Err == nil {
		return
	}
	group.lock.Lock()
	group.deleteErrs = append(group.deleteErrs, deleteResult)
	group.lock.Unlock()
}

func (group *DeletesGroup) DeleteList(bucket infra.Bucket, listIDsChan chan ListResult) {
	group.wg.Go(func() {
		for listResult := range listIDsChan {
			slog.InfoContext(group.context, "deleting listed ids", "bucket", bucket, "listResult", listResult)

			var deleteResult DeleteResult

			if listResult.Err != nil {
				deleteResult = DeleteResult{Bucket: listResult.Bucket, Prefix: listResult.Prefix, Err: listResult.Err}
			} else {
				deleteResult = DeleteObjects(group.context, bucket, listResult.Keys)
			}

			group.AddResult(deleteResult)
		}
	})
}

func (group *DeletesGroup) deleteIDs(bucket infra.Bucket, keys []string) {
	group.wg.Go(func() {
		deleteResult := DeleteObjects(group.context, bucket, keys)
		group.AddResult(deleteResult)
	})
}

func (group *DeletesGroup) Wait() []DeleteResult {
	group.wg.Wait()
	if len(group.deleteErrs) == 0 {
		slog.InfoContext(group.context, "finished delete objects supervisor")
	} else {
		slog.ErrorContext(group.context, "finished delete objects supervisor", "errs", group.deleteErrs)
	}
	return group.deleteErrs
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

	deletes := newDeletesGroup(ctx)

	for cnctPrefix := range cnctPrefixes {
		deletes.DeleteList(ctx.S3Client.CnctBucket, ListObjectsByPrefix(ctx, ctx.S3Client.CnctBucket, cnctPrefix))
	}

	// in addition to deleting each cnct by prefix, we need to parse the acctID and create an acctPrefix to delete txns and holdings.
	listAccts := newListAcctsGroup(ctx)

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

	return deletes.Wait()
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

	deletes := newDeletesGroup(ctx)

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

	return deletes.Wait()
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

	deletes := newDeletesGroup(ctx)

	for prefix := range prefixes {
		deletes.DeleteList(prefix.Bucket, ListObjectsByPrefix(ctx, prefix.Bucket, prefix.Value))
	}

	return deletes.Wait()
}

type ListResult struct {
	Bucket infra.Bucket
	Prefix string
	Keys   []string
	Err    error
}

// ListObjectsBufSize is the number of elements a list job can run ahead of a consumer by
const ListObjectsBufSize = 6

// ListObjectsByPrefix lists all object keys for a certain prefix in a Bucket and streams each page of data through a channel as they come.
// aws s3 API does not support multiple buckets/prefixes per call, so each Bucket prefix needs its own api call.
func ListObjectsByPrefix(ctx Context, bucket infra.Bucket, prefix string) chan ListResult {
	resultsChan := make(chan ListResult, ListObjectsBufSize)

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

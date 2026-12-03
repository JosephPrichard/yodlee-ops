package svc

import (
	"fmt"
	"strings"
	"time"
	"yodleeops/external/yodlee"
	"yodleeops/infra"
)

type YodleeWrapper[Inner YodleeInput] interface {
	Inner() *Inner
	ProfileID() string
}

type YodleeInput interface {
	yodlee.DataExtractsProviderAccount |
		yodlee.DataExtractsAccount |
		yodlee.DataExtractsHolding |
		yodlee.DataExtractsTransaction |
		yodlee.ProviderAccount |
		yodlee.Account |
		yodlee.Holding |
		yodlee.TransactionWithDateTime
}

// Ops data types are wrappers for yodlee data types that add some additional context to the data type.

type OpsFiMessage struct {
	ProfileID   string      `json:"profileId"`
	Timestamp   time.Time   `json:"timestamp"`
	OriginTopic infra.Topic `json:"originTopic"`
}

type OpsFiWrapper[Data YodleeInput] struct {
	OpsFiMessage
	Data *Data `json:"data"`
}

func (r OpsFiWrapper[Data]) Inner() *Data      { return r.Data }
func (r OpsFiWrapper[Data]) ProfileID() string { return r.OpsFiMessage.ProfileID }

type OpsProviderAccountRefresh = OpsFiWrapper[yodlee.DataExtractsProviderAccount]

type OpsAccountRefresh = OpsFiWrapper[yodlee.DataExtractsAccount]

type OpsHoldingRefresh = OpsFiWrapper[yodlee.DataExtractsHolding]

type OpsTransactionRefresh = OpsFiWrapper[yodlee.DataExtractsTransaction]

type OpsProviderAccount = OpsFiWrapper[yodlee.ProviderAccount]

type OpsAccount = OpsFiWrapper[yodlee.Account]

type OpsHolding = OpsFiWrapper[yodlee.Holding]

type OpsTransaction = OpsFiWrapper[yodlee.TransactionWithDateTime]

const (
	DeleteKind = "delete"
	ListKind   = "list"
)

type DeleteRetry struct {
	Kind   string       `json:"kind"` // either 'list' or 'delete'
	Bucket infra.Bucket `json:"bucket"`
	Prefix string       `json:"prefix"`
	Keys   []string     `json:"keys"`
}

func wrapProviderAccounts(providerAccounts []*yodlee.ProviderAccount) any {
	return yodlee.ProviderAccountResponse{ProviderAccount: providerAccounts}
}

func wrapAccounts(accounts []*yodlee.Account) any {
	return yodlee.AccountResponse{Account: accounts}
}

func wrapHoldings(holdings []*yodlee.Holding) any {
	return yodlee.HoldingResponse{Holding: holdings}
}

func wrapTransactions(transactions []*yodlee.TransactionWithDateTime) any {
	return yodlee.TransactionResponse{Transaction: transactions}
}

type OpsFiMetadata struct {
	Key          string
	LastModified time.Time
	// parsed key data - any unused fields will be zeroed out.
	ProfileID         string
	ProviderAccountID string
	PartyIDTypeCd     string
	AccountID         string
	ElementID         string
	LastUpdated       time.Time
}

type ParseOpsFiMetadataError struct {
	Key              string
	Bucket           infra.Bucket
	WantTokenCount   int
	ActualTokenCount int
}

func (e ParseOpsFiMetadataError) Error() string {
	return fmt.Sprintf("invalid key for bucket %s, %s: expected %d tokens, got %d", e.Bucket, e.Key, e.WantTokenCount, e.ActualTokenCount)
}

func TimeParseLax(dateString string) (time.Time, error) {
	for _, layout := range []string{
		time.RFC3339,
		time.RFC3339Nano,
		time.DateOnly,
	} {
		if t, err := time.Parse(layout, dateString); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("parse time with any known layout: %s", dateString)
}

func (o *OpsFiMetadata) ParseOpsFiMetadata(buckets infra.BucketsConfig, bucket infra.Bucket, key string) error {
	tokens := strings.Split(key, "/")

	switch bucket {
	case buckets.CnctBucket:
		wantTokenCount := 4
		if len(tokens) != wantTokenCount {
			return ParseOpsFiMetadataError{Key: key, Bucket: bucket, WantTokenCount: wantTokenCount, ActualTokenCount: len(tokens)}
		}
		o.ProfileID = tokens[0]
		o.ProviderAccountID = tokens[1]
		o.PartyIDTypeCd = tokens[2]
	case buckets.AcctBucket:
		wantTokenCount := 5
		if len(tokens) != wantTokenCount {
			return ParseOpsFiMetadataError{Key: key, Bucket: bucket, WantTokenCount: wantTokenCount, ActualTokenCount: len(tokens)}
		}
		o.ProfileID = tokens[0]
		o.ProviderAccountID = tokens[1]
		o.PartyIDTypeCd = tokens[2]
		o.AccountID = tokens[3]
	case buckets.HoldBucket, buckets.TxnBucket:
		wantTokenCount := 5
		if len(tokens) != wantTokenCount {
			return ParseOpsFiMetadataError{Key: key, Bucket: bucket, WantTokenCount: wantTokenCount, ActualTokenCount: len(tokens)}
		}
		o.ProfileID = tokens[0]
		o.PartyIDTypeCd = tokens[1]
		o.AccountID = tokens[2]
		o.ElementID = tokens[3]
	default:
		return fmt.Errorf("invalid bucket %s", bucket)
	}

	lastUpdated, err := TimeParseLax(tokens[len(tokens)-1])
	if err != nil {
		return err
	}
	o.LastUpdated = lastUpdated

	return nil
}

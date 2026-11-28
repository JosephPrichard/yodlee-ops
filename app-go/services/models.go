package svc

import (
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

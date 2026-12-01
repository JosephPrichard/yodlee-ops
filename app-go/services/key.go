package svc

import (
	"fmt"
	"strconv"
	"strings"
)

// PartyTypeCd For the purposes of this app, it is safe to assume this is always 1 (for now). Other type codes may be added later.
const PartyTypeCd = "1"

type CnctKey struct {
	ProfileId string
	CnctID    int64
	UpdtTs    string
}

func (k CnctKey) String() string {
	return fmt.Sprintf("%s/%s/%d/%s", k.ProfileId, PartyTypeCd, k.CnctID, k.UpdtTs)
}

func (k CnctKey) PrefixString() string {
	return fmt.Sprintf("%s/%s/%d", k.ProfileId, PartyTypeCd, k.CnctID)
}

type AcctKey struct {
	ProfileId string
	CnctID    int64
	AcctID    int64
	UpdtTs    string
}

func (k AcctKey) String() string {
	return fmt.Sprintf("%s/%s/%d/%d/%s", k.ProfileId, PartyTypeCd, k.CnctID, k.AcctID, k.UpdtTs)
}

func (k AcctKey) PrefixString() string {
	return fmt.Sprintf("%s/%s/%d/%d", k.ProfileId, PartyTypeCd, k.CnctID, k.AcctID)
}

func (k AcctKey) MemberPrefixString() string {
	return fmt.Sprintf("%s/%s/%d", k.ProfileId, PartyTypeCd, k.AcctID)
}

func ParseAcctKey(acctKeyStr string) (AcctKey, error) {
	tokens := strings.Split(acctKeyStr, "/")
	if len(tokens) != 5 {
		return AcctKey{}, fmt.Errorf("invalid AcctKey %s: expected 5 tokens, got %d", acctKeyStr, len(tokens))
	}

	profileId := tokens[0]

	cnctIdStr := tokens[2]
	cnctId, err := strconv.ParseInt(cnctIdStr, 10, 64)
	if err != nil {
		return AcctKey{}, fmt.Errorf("invalid AcctKey %s: invalid cnctId %s: %w", acctKeyStr, cnctIdStr, err)
	}

	acctIdStr := tokens[3]
	acctId, err := strconv.ParseInt(acctIdStr, 10, 64)
	if err != nil {
		return AcctKey{}, fmt.Errorf("invalid AcctKey %s: invalid acctId %s: %w", acctKeyStr, acctIdStr, err)
	}

	updtTs := tokens[4]

	return AcctKey{ProfileId: profileId, CnctID: cnctId, AcctID: acctId, UpdtTs: updtTs}, nil
}

type TxnKey struct {
	ProfileId string
	AcctID    int64
	TxnID     int64
	TxnDt     string
}

func (k TxnKey) String() string {
	return fmt.Sprintf("%s/%s/%d/%d/%s", k.ProfileId, PartyTypeCd, k.AcctID, k.TxnID, k.TxnDt)
}

func (k TxnKey) PrefixString() string {
	return fmt.Sprintf("%s/%s/%d/%d", k.ProfileId, PartyTypeCd, k.AcctID, k.TxnID)
}

type HoldKey struct {
	ProfileId string
	AcctID    int64
	HoldID    int64
	UpdtTs    string
}

func (k HoldKey) String() string {
	return fmt.Sprintf("%s/%s/%d/%d/%s", k.ProfileId, PartyTypeCd, k.AcctID, k.HoldID, k.UpdtTs)
}

func (k HoldKey) PrefixString() string {
	return fmt.Sprintf("%s/%s/%d/%d", k.ProfileId, PartyTypeCd, k.AcctID, k.HoldID)
}

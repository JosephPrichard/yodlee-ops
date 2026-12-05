package svc

import (
	"encoding/json"
	"testing"
	"yodleeops/testutil/fakes"

	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
)

func TestConsumerHandler_ConsumeClaim(t *testing.T) {
	type testValue struct {
		ID   string `json:"id"`
		Num  int    `json:"num"`
		Name string `json:"name"`
	}

	var capturedKey string
	var capturedValue testValue

	onMessage := func(ctx Context, key string, value testValue) {
		capturedKey = key
		capturedValue = value
	}
	consumer := &ConsumerHandler[testValue]{handler: onMessage}

	payload := testValue{
		ID:   "abc",
		Num:  42,
		Name: "hello",
	}
	raw, err := json.Marshal(payload)
	require.NoError(t, err)

	msg := &sarama.ConsumerMessage{Key: []byte("key"), Value: raw}
	claim := &fakes.SaramaClaim{
		MsgChan: make(chan *sarama.ConsumerMessage, 1),
	}
	session := &fakes.SaramaSession{}

	claim.MsgChan <- msg
	close(claim.MsgChan)

	err = consumer.ConsumeClaim(session, claim)
	require.NoError(t, err)

	require.Equal(t, "key", capturedKey)
	require.Equal(t, payload.ID, capturedValue.ID)
	require.Equal(t, payload.Num, capturedValue.Num)
	require.Equal(t, payload.Name, capturedValue.Name)
}

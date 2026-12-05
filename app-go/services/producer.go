package svc

import (
	"encoding/json"
	"log/slog"
	"yodleeops/infra"

	"github.com/IBM/sarama"
)

type JsonMessage struct {
	Key   string
	Topic infra.Topic
	Value any
}

func ProduceDeleteErrors(ctx Context, profileId string, deleteErrs []DeleteResult) {
	if len(deleteErrs) == 0 {
		return
	}

	var deleteErrorMsgs []JsonMessage
	for _, deleteErr := range deleteErrs {
		var kind string
		if deleteErr.Prefix != "" {
			kind = ListKind
		} else if len(deleteErr.Keys) > 0 {
			kind = DeleteKind
		} else {
			slog.WarnContext(ctx, "Kafka: skipping an empty delete result while producing", "deleteErr", deleteErr)
			continue
		}

		deleteRetry := DeleteRetry{
			Kind:   kind,
			Bucket: deleteErr.Bucket,
			Prefix: deleteErr.Prefix,
			Keys:   deleteErr.Keys,
		}
		slog.InfoContext(ctx, "Kafka: producing delete error", "topic", ctx.KafkaConfig.DeleteRetryTopic, "deleteRetry", deleteRetry)

		deleteErrorMsgs = append(deleteErrorMsgs, JsonMessage{
			Key:   profileId,
			Topic: ctx.KafkaConfig.DeleteRetryTopic.Name,
			Value: deleteRetry,
		})
	}

	for _, msg := range deleteErrorMsgs {
		produceJsonMessage(ctx, msg)
	}
}

type BroadcastInput[Inner YodleeInput] struct {
	// content of the fi messages, data extracts, response, etc.
	FiMessages  []OpsFiWrapper[Inner] `json:"messages"`
	OriginTopic infra.Topic           `json:"originTopic"`
}

func ProducePutResults[Inner YodleeInput](
	ctx Context,
	topic infra.Topic,
	key string,
	putResults []PutResult[OpsFiWrapper[Inner]],
	mapInputs func([]*Inner) any,
) {
	var successUploads []OpsFiWrapper[Inner]
	var errInputs []*Inner

	for _, putErr := range putResults {
		if putErr.Err == nil {
			successUploads = append(successUploads, putErr.Input)
		} else {
			errInputs = append(errInputs, putErr.Input.Inner())
		}
	}

	if len(successUploads) > 0 {
		// write success uploads with a small wrapper describing the Topic the upload originally came from (for broadcasting).
		produceJsonMessage(ctx, JsonMessage{
			Topic: ctx.KafkaConfig.BroadcastTopic.Name,
			Value: BroadcastInput[Inner]{FiMessages: successUploads, OriginTopic: topic},
		})
	}
	if len(errInputs) > 0 {
		// maps the failed inputs into a new datastructures or writes as is
		// mapInputs guarantees that `writeErrInputs` is the same type that `e.OriginTopic` expects.
		var writeErrInputs any = errInputs
		if mapInputs != nil {
			writeErrInputs = mapInputs(errInputs)
		}
		produceJsonMessage(ctx, JsonMessage{
			Topic: topic,
			Key:   key,
			Value: writeErrInputs,
		})
	}
}

func produceJsonMessage(ctx Context, message JsonMessage) {
	inputBytes, err := json.Marshal(message.Value)
	if err != nil {
		slog.ErrorContext(ctx, "failed to republish json messages", "err", err)
		return
	}
	slog.InfoContext(ctx, "Kafka: producing json messages", "topic", message.Topic, "size", len(inputBytes), "json", string(inputBytes))

	messages := &sarama.ProducerMessage{
		Key:   sarama.ByteEncoder(message.Key),
		Topic: message.Topic,
		Value: sarama.ByteEncoder(inputBytes),
	}
	select {
	case ctx.Producer.Input() <- messages:
	case <-ctx.Done():
		return
	}
}

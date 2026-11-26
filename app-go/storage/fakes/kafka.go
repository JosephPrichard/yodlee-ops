package fakes

import (
	"context"

	"github.com/IBM/sarama"
)

type SaramaClaim struct {
	MsgChan chan *sarama.ConsumerMessage
}

func (f *SaramaClaim) Messages() <-chan *sarama.ConsumerMessage {
	return f.MsgChan
}

func (f *SaramaClaim) InitialOffset() int64       { return 0 }
func (f *SaramaClaim) Topic() string              { return "test-topic" }
func (f *SaramaClaim) Partition() int32           { return 0 }
func (f *SaramaClaim) HighWaterMarkOffset() int64 { return 0 }

type SaramaSession struct{}

func (f *SaramaSession) MarkMessage(_ *sarama.ConsumerMessage, _ string) {}
func (f *SaramaSession) Commit()                                         {}
func (f *SaramaSession) ResetOffset(string, int32, int64, string)        {}
func (f *SaramaSession) Claims() map[string][]int32                      { return nil }
func (f *SaramaSession) MemberID() string                                { return "" }
func (f *SaramaSession) GenerationID() int32                             { return 0 }
func (f *SaramaSession) MarkOffset(string, int32, int64, string)         {}
func (f *SaramaSession) Context() context.Context                        { return context.Background() }

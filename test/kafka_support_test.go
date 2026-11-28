package bookoverflow_test

import (
	"context"
	"testing"
	"time"

	"github.com/deployagram/deployagram-go-bookoverflow-gotest-gock-sarama-demo/bookoverflow"
	"github.com/IBM/sarama"
	"github.com/stretchr/testify/require"
)

// givenUniqueTopic creates a topic of its own for the test, and returns its name.
func givenUniqueTopic(t *testing.T) string {
	t.Helper()
	topic := topicBase + "-" + randomSuffix(t)
	admin, err := sarama.NewClusterAdmin(brokers, sarama.NewConfig())
	require.NoError(t, err)
	defer admin.Close()
	require.NoError(t, admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false))
	return topic
}

// readOneSuggestion reads the first message on topic from the beginning, and decodes it.
func readOneSuggestion(t *testing.T, topic string) bookoverflow.SuggestionMessage {
	t.Helper()
	consumer, err := sarama.NewConsumer(brokers, sarama.NewConfig())
	require.NoError(t, err)
	defer consumer.Close()
	partition, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
	require.NoError(t, err)
	defer partition.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	select {
	case msg := <-partition.Messages():
		var decoded bookoverflow.SuggestionMessage
		require.NoError(t, schemaRegistry().Decode(context.Background(), msg.Value, &decoded))
		return decoded
	case <-ctx.Done():
		require.FailNow(t, "no message arrived on "+topic)
	}
	return bookoverflow.SuggestionMessage{}
}

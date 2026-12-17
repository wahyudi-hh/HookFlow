package event

import (
	"context"
	"errors"
	"testing"

	"github.com/segmentio/kafka-go"
)

type mockKafkaReader struct {
	readMessage  kafka.Message
	fetchMessage kafka.Message

	readError   error
	fetchError  error
	commitError error
	closeError  error

	readCalled   bool
	fetchCalled  bool
	commitCalled bool
	closeCalled  bool

	commitMessages []kafka.Message
}

func (m *mockKafkaReader) ReadMessage(ctx context.Context) (kafka.Message, error) {
	m.readCalled = true
	return m.readMessage, m.readError
}

func (m *mockKafkaReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	m.fetchCalled = true
	return m.fetchMessage, m.fetchError
}

func (m *mockKafkaReader) CommitMessages(ctx context.Context, messages ...kafka.Message) error {
	m.commitCalled = true
	m.commitMessages = append(m.commitMessages, messages...)
	return m.commitError
}

func (m *mockKafkaReader) Close() error {
	m.closeCalled = true
	return m.closeError
}

func TestKafkaConsumer_Read(t *testing.T) {
	expectedMessage := kafka.Message{
		Key:   []byte("event-123"),
		Value: []byte(`{"type": "order-created"}`),
	}

	reader := &mockKafkaReader{
		readMessage: expectedMessage,
	}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	message, err := consumer.Read(context.Background())
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if !reader.readCalled {
		t.Fatalf("Expected ReadMessage to be called")
	}

	if string(message.Key) != string(expectedMessage.Key) {
		t.Fatalf("Expected message key %s, got %s", expectedMessage.Key, message.Key)
	}

	if string(message.Value) != string(expectedMessage.Value) {
		t.Fatalf("Expected message value %s, got %s", expectedMessage.Value, message.Value)
	}
}

func TestKafkaConsumer_Read_Error(t *testing.T) {
	expectedError := errors.New("kafka connection failed")

	reader := &mockKafkaReader{
		readError: expectedError,
	}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	_, err := consumer.Read(context.Background())
	if !errors.Is(err, expectedError) {
		t.Fatalf("Expected error %v, got %v", expectedError, err)
	}

	if !reader.readCalled {
		t.Fatalf("Expected ReadMessage to be called")
	}
}

func TestKafkaConsumer_Fetch(t *testing.T) {
	expectedMessage := kafka.Message{
		Key:   []byte("event-123"),
		Value: []byte(`{"type": "order-created"}`),
	}

	reader := &mockKafkaReader{
		fetchMessage: expectedMessage,
	}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	message, err := consumer.Fetch(context.Background())
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if !reader.fetchCalled {
		t.Fatalf("Expected FetchMessage to be called")
	}

	if string(message.Key) != string(expectedMessage.Key) {
		t.Fatalf("Expected message key %s, got %s", expectedMessage.Key, message.Key)
	}

	if string(message.Value) != string(expectedMessage.Value) {
		t.Fatalf("Expected message value %s, got %s", expectedMessage.Value, message.Value)
	}

	if reader.readCalled {
		t.Fatalf("Expected ReadMessage to not be called")
	}
}

func TestKafkaConsumer_Fetch_Error(t *testing.T) {
	expectedError := errors.New("kafka connection failed")

	reader := &mockKafkaReader{
		fetchError: expectedError,
	}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	_, err := consumer.Fetch(context.Background())
	if !errors.Is(err, expectedError) {
		t.Fatalf("Expected error %v, got %v", expectedError, err)
	}

	if !reader.fetchCalled {
		t.Fatalf("Expected FetchMessage to be called")
	}
}

func TestKafkaConsumer_Commit(t *testing.T) {
	expectedMessage := kafka.Message{
		Key:   []byte("event-123"),
		Value: []byte(`{"type": "order-created"}`),
	}

	reader := &mockKafkaReader{}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	err := consumer.Commit(context.Background(), expectedMessage)
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if !reader.commitCalled {
		t.Fatalf("Expected CommitMessages to be called")
	}

	if len(reader.commitMessages) != 1 {
		t.Fatalf("Expected 1 committed message, got %d", len(reader.commitMessages))
	}

	if string(reader.commitMessages[0].Key) != string(expectedMessage.Key) {
		t.Fatalf("Expected committed message key %s, got %s", expectedMessage.Key, reader.commitMessages[0].Key)
	}

	if string(reader.commitMessages[0].Value) != string(expectedMessage.Value) {
		t.Fatalf("Expected committed message value %s, got %s", expectedMessage.Value, reader.commitMessages[0].Value)
	}
}

func TestKafkaConsumer_Commit_Error(t *testing.T) {
	expectedError := errors.New("kafka commit failed")

	reader := &mockKafkaReader{
		commitError: expectedError,
	}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	err := consumer.Commit(context.Background(), kafka.Message{})
	if !errors.Is(err, expectedError) {
		t.Fatalf("Expected error %v, got %v", expectedError, err)
	}

	if !reader.commitCalled {
		t.Fatalf("Expected CommitMessages to be called")
	}
}

func TestKafkaConsumer_Close(t *testing.T) {
	reader := &mockKafkaReader{}

	consumer := &KafkaConsumer{
		reader: reader,
	}

	err := consumer.Close()
	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}

	if !reader.closeCalled {
		t.Fatalf("Expected Close to be called")
	}
}

func TestKafkaConsumer_Close_Error(t *testing.T) {
	expectedError := errors.New("kafka close failed")

	reader := &mockKafkaReader{
		closeError: expectedError,
	}
	consumer := &KafkaConsumer{
		reader: reader,
	}
	err := consumer.Close()
	if !errors.Is(err, expectedError) {
		t.Fatalf("Expected error %v, got %v", expectedError, err)
	}

	if !reader.closeCalled {
		t.Fatalf("Expected Close to be called")
	}
}

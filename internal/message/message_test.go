package message

import (
	"testing"
)

func TestMessageStruct(t *testing.T) {
	msg := Message{
		Topic: "test/topic",
		Msg:   "test message",
	}

	if msg.Topic != "test/topic" {
		t.Errorf("Expected topic 'test/topic', got '%s'", msg.Topic)
	}
	if msg.Msg != "test message" {
		t.Errorf("Expected message 'test message', got '%s'", msg.Msg)
	}
}

func TestMessageZeroValue(t *testing.T) {
	var msg Message

	if msg.Topic != "" {
		t.Errorf("Expected empty topic, got '%s'", msg.Topic)
	}
	if msg.Msg != "" {
		t.Errorf("Expected empty message, got '%s'", msg.Msg)
	}
}

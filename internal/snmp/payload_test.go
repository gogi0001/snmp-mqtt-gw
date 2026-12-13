package snmp

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
	"github.com/gosnmp/gosnmp"
)

func newPayloadDevice() *Device {
	return &Device{
		Name: "test-device",
		Channels: []Channel{
			{Name: "sysDescr", Oid: "1.3.6.1.2.1.1.1.0"},
			{Name: "temp", Oid: "1.3.6.1.4.1.40418.2.4.4.2.2.0", Scale: 0.1},
			{Name: "counter", Oid: "1.3.6.1.4.1.40418.2.4.4.2.4.0"},
		},
	}
}

// Значения OctetString с кавычками и слэшами раньше ломали JSON,
// потому что нагрузка собиралась конкатенацией строк.
func TestBuildPayloadEscapesOctetString(t *testing.T) {
	device := newPayloadDevice()
	value := `say "hi" \ and кодировка`

	payload, err := device.buildPayload([]gosnmp.SnmpPDU{
		{
			Name:  ".1.3.6.1.2.1.1.1.0",
			Type:  gosnmp.OctetString,
			Value: []byte(value),
		},
	})
	if err != nil {
		t.Fatalf("buildPayload: %v", err)
	}

	var decoded map[string]string
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload is not valid JSON: %v (%s)", err, payload)
	}
	if decoded["sysDescr"] != value {
		t.Fatalf("expected %q, got %q", value, decoded["sysDescr"])
	}
}

func TestBuildPayloadNumbers(t *testing.T) {
	device := newPayloadDevice()

	payload, err := device.buildPayload([]gosnmp.SnmpPDU{
		{
			Name:  ".1.3.6.1.4.1.40418.2.4.4.2.2.0",
			Type:  gosnmp.Integer,
			Value: 123,
		},
		{
			Name:  ".1.3.6.1.4.1.40418.2.4.4.2.4.0",
			Type:  gosnmp.Integer,
			Value: 42,
		},
	})
	if err != nil {
		t.Fatalf("buildPayload: %v", err)
	}

	var decoded map[string]json.Number
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload is not valid JSON: %v (%s)", err, payload)
	}
	if got := decoded["temp"].String(); got != "12.30" {
		t.Errorf("scaled value: expected 12.30, got %s", got)
	}
	if got := decoded["counter"].String(); got != "42" {
		t.Errorf("plain value: expected 42, got %s", got)
	}
}

func TestBuildPayloadSkipsUnknownOid(t *testing.T) {
	device := newPayloadDevice()

	payload, err := device.buildPayload([]gosnmp.SnmpPDU{
		{Name: ".9.9.9.9", Type: gosnmp.Integer, Value: 1},
		{Name: ".1.3.6.1.2.1.1.1.0", Type: gosnmp.OctetString, Value: []byte("ok")},
	})
	if err != nil {
		t.Fatalf("buildPayload: %v", err)
	}

	var decoded map[string]interface{}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload is not valid JSON: %v (%s)", err, payload)
	}
	if len(decoded) != 1 {
		t.Fatalf("expected only known oid, got %v", decoded)
	}
	if decoded["sysDescr"] != "ok" {
		t.Fatalf("expected sysDescr=ok, got %v", decoded["sysDescr"])
	}
}

func TestErrorPayloadIsValidJSON(t *testing.T) {
	err := errors.New(`Get() failed: timeout for "1.3.6.1" \ retries`)

	payload := errorPayload(err)

	var decoded map[string]string
	if unmarshalErr := json.Unmarshal([]byte(payload), &decoded); unmarshalErr != nil {
		t.Fatalf("error payload is not valid JSON: %v (%s)", unmarshalErr, payload)
	}
	if decoded["error"] != err.Error() {
		t.Fatalf("expected %q, got %q", err.Error(), decoded["error"])
	}
}

// Закрытие соединения до первого успешного Connect() раньше паниковало:
// Server.Conn == nil.
func TestCloseConnNilSafe(t *testing.T) {
	device := &Device{Server: &gosnmp.GoSNMP{}}
	device.closeConn()

	empty := &Device{}
	empty.closeConn()
}

// Остановка до первого подключения не должна паниковать (Conn == nil).
func TestHandlerStopsBeforeConnect(t *testing.T) {
	device, err := NewDevice(&Configuration{
		Name:         "never-connected",
		Address:      "invalid.invalid",
		Port:         161,
		Community:    "public",
		SnmpVersion:  "2c",
		SnmpTimeout:  1,
		PollInterval: 10,
		Channels: []ChannelConfiguration{
			{Name: "sysName", Oid: "1.3.6.1.2.1.1.5.0"},
		},
	})
	if err != nil {
		t.Fatalf("NewDevice: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	device.Handler(ctx, make(chan *message.Message, 1))
}

// Отмена контекста во время неудачных попыток подключения должна
// завершать Handler, а не крутить цикл до перезапуска процесса.
func TestHandlerStopsWhileReconnecting(t *testing.T) {
	device, err := NewDevice(&Configuration{
		Name:         "reconnecting",
		Address:      "invalid.invalid",
		Port:         161,
		Community:    "public",
		SnmpVersion:  "2c",
		SnmpTimeout:  1,
		PollInterval: 10,
		Channels: []ChannelConfiguration{
			{Name: "sysName", Oid: "1.3.6.1.2.1.1.5.0"},
		},
	})
	if err != nil {
		t.Fatalf("NewDevice: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		device.Handler(ctx, make(chan *message.Message, 1))
		close(stopped)
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("Handler did not stop after context cancellation")
	}
}

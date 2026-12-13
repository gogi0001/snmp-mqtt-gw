package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestNewConfiguration_ParsesDevices(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	body := `{
		"debug": true,
		"mqtt": {"server": "tcp://localhost:1883", "base_topic": "snmp2mqtt"},
		"devices": [{
			"name": "snr_erd",
			"address": "192.0.2.10",
			"port": 161,
			"community": "public",
			"snmp_version": "2c",
			"snmp_timeout": 5,
			"poll_interval": 5000,
			"channels": [{"name": "temp", "oid": "1.3.6.1.4.1.40418.2.4.4.2.2.0", "scale": 0.1}]
		}]
	}`
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}

	conf, err := NewConfiguration(path)
	if err != nil {
		t.Fatalf("NewConfiguration: %v", err)
	}
	if len(conf.Devices) != 1 {
		t.Fatalf("expected 1 device, got %d", len(conf.Devices))
	}
	device := conf.Devices[0]
	if device.Name != "snr_erd" || device.Address != "192.0.2.10" || device.Port != 161 {
		t.Fatalf("unexpected device: %+v", device)
	}
	if len(device.Channels) != 1 || device.Channels[0].Scale != 0.1 {
		t.Fatalf("unexpected channels: %+v", device.Channels)
	}
}

// Ошибки конфигурации должны оборачивать ErrUnconfigured,
// чтобы вызывающий код мог их различать через errors.Is.
func TestNewConfiguration_WrapsErrUnconfigured(t *testing.T) {
	_, err := NewConfiguration(filepath.Join(t.TempDir(), "absent.json"))
	if !errors.Is(err, ErrUnconfigured) {
		t.Fatalf("expected ErrUnconfigured, got %v", err)
	}

	path := filepath.Join(t.TempDir(), "broken.json")
	if writeErr := os.WriteFile(path, []byte("{broken"), 0644); writeErr != nil {
		t.Fatal(writeErr)
	}
	if _, err := NewConfiguration(path); !errors.Is(err, ErrUnconfigured) {
		t.Fatalf("expected ErrUnconfigured for broken JSON, got %v", err)
	}
}

package snmp

import (
	"testing"
)

func TestNewDevice(t *testing.T) {
	conf := &Configuration{
		Name:         "test-device",
		Address:      "127.0.0.1",
		Port:         161,
		Community:    "public",
		SnmpVersion:  "2c",
		SnmpTimeout:  5,
		PollInterval: 10000,
		Channels: []ChannelConfiguration{
			{
				Name:  "sysDescr",
				Oid:   "1.3.6.1.2.1.1.1.0",
				Scale: 0,
			},
		},
	}

	device, err := NewDevice(conf)
	if err != nil {
		t.Fatalf("NewDevice failed: %v", err)
	}

	if device.Name != "test-device" {
		t.Errorf("Expected name 'test-device', got '%s'", device.Name)
	}
	if device.Address != "127.0.0.1" {
		t.Errorf("Expected address '127.0.0.1', got '%s'", device.Address)
	}
	if device.Port != 161 {
		t.Errorf("Expected port 161, got %d", device.Port)
	}
	if device.Community != "public" {
		t.Errorf("Expected community 'public', got '%s'", device.Community)
	}
	if device.SnmpVersion != "2c" {
		t.Errorf("Expected SNMP version '2c', got '%s'", device.SnmpVersion)
	}
	if device.SnmpTimeout != 5 {
		t.Errorf("Expected SNMP timeout 5, got %d", device.SnmpTimeout)
	}
	if device.PollInterval != 10000 {
		t.Errorf("Expected poll interval 10000, got %d", device.PollInterval)
	}
	if len(device.Channels) != 1 {
		t.Errorf("Expected 1 channel, got %d", len(device.Channels))
	}
	if device.Channels[0].Name != "sysDescr" {
		t.Errorf("Expected channel name 'sysDescr', got '%s'", device.Channels[0].Name)
	}
	if device.Channels[0].Oid != "1.3.6.1.2.1.1.1.0" {
		t.Errorf("Expected OID '1.3.6.1.2.1.1.1.0', got '%s'", device.Channels[0].Oid)
	}
	if device.Channels[0].Scale != 0 {
		t.Errorf("Expected scale 0, got %f", device.Channels[0].Scale)
	}
	if device.Ready != false {
		t.Error("Device should not be ready until connected")
	}
	if device.Server == nil {
		t.Error("SNMP server should be initialized")
	}
}

func TestNewDeviceInvalidVersion(t *testing.T) {
	conf := &Configuration{
		Name:         "test-device",
		Address:      "127.0.0.1",
		Port:         161,
		Community:    "public",
		SnmpVersion:  "invalid", // Неверная версия
		SnmpTimeout:  5,
		PollInterval: 10000,
		Channels: []ChannelConfiguration{
			{
				Name:  "sysDescr",
				Oid:   "1.3.6.1.2.1.1.1.0",
				Scale: 0,
			},
		},
	}

	device, err := NewDevice(conf)
	if err != nil {
		t.Fatalf("NewDevice should handle invalid version gracefully, got error: %v", err)
	}
	if device == nil {
		t.Error("NewDevice should return device even with invalid version")
	}
	// SNMP server будет создан, но с дефолтной версией или паникой при коннекте
}

func TestGetChannelByOid(t *testing.T) {
	device := &Device{
		Channels: []Channel{
			{Name: "channel1", Oid: "1.2.3.4.5"},
			{Name: "channel2", Oid: "1.2.3.4.6"},
			{Name: "channel3", Oid: "1.2.3.4.7"},
		},
	}

	// Тест точного совпадения
	channel, err := device.GetChannelByOid("1.2.3.4.5")
	if err != nil {
		t.Errorf("GetChannelByOid failed: %v", err)
	}
	if channel.Name != "channel1" {
		t.Errorf("Expected channel 'channel1', got '%s'", channel.Name)
	}

	// Тест с точкой в начале
	channel, err = device.GetChannelByOid(".1.2.3.4.6")
	if err != nil {
		t.Errorf("GetChannelByOid failed with dot prefix: %v", err)
	}
	if channel.Name != "channel2" {
		t.Errorf("Expected channel 'channel2', got '%s'", channel.Name)
	}

	// Тест несуществующего OID
	channel, err = device.GetChannelByOid("1.2.3.4.8")
	if err == nil {
		t.Error("Expected error for non-existent OID")
	}
	if channel != nil {
		t.Error("Expected nil channel for non-existent OID")
	}
}

func TestChannelConfigurationValidation(t *testing.T) {
	tests := []struct {
		name    string
		channel ChannelConfiguration
		wantErr bool
	}{
		{
			name: "valid channel",
			channel: ChannelConfiguration{
				Name:  "test",
				Oid:   "1.2.3.4.5",
				Scale: 1.0,
			},
			wantErr: false,
		},
		{
			name: "zero scale",
			channel: ChannelConfiguration{
				Name:  "test",
				Oid:   "1.2.3.4.5",
				Scale: 0,
			},
			wantErr: false,
		},
		{
			name: "empty name",
			channel: ChannelConfiguration{
				Name:  "",
				Oid:   "1.2.3.4.5",
				Scale: 1.0,
			},
			wantErr: false, // Имя может быть пустым, но нежелательно
		},
		{
			name: "empty OID",
			channel: ChannelConfiguration{
				Name:  "test",
				Oid:   "",
				Scale: 1.0,
			},
			wantErr: false, // OID может быть пустым, но вызовет ошибку позже
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := &Configuration{
				Name:         "test-device",
				Address:      "127.0.0.1",
				Port:         161,
				Community:    "public",
				SnmpVersion:  "2c",
				SnmpTimeout:  5,
				PollInterval: 10000,
				Channels:     []ChannelConfiguration{tt.channel},
			}

			device, err := NewDevice(conf)
			if tt.wantErr {
				if err == nil {
					t.Error("Expected error but got none")
				}
			} else {
				if err != nil {
					t.Errorf("Did not expect error but got: %v", err)
				}
				if device == nil {
					t.Error("Expected device but got nil")
				}
			}
		})
	}
}

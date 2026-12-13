package config

import (
	"os"
	"testing"
)

func TestNewConfiguration_ValidJSON(t *testing.T) {
	// Создаем временный файл с валидным JSON
	tmpFile, err := os.CreateTemp("", "test-config-*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())

	// Пишем валидный конфиг
	configContent := `{
		"debug": true,
		"mqtt": {
			"server": "tcp://localhost:1883",
			"base_topic": "test",
			"client_id": "test-client"
		},
		"devices": []
	}`
	if err := os.WriteFile(tmpFile.Name(), []byte(configContent), 0644); err != nil {
		t.Fatal(err)
	}

	// Тестируем загрузку
	conf, err := NewConfiguration(tmpFile.Name())
	if err != nil {
		t.Errorf("NewConfiguration failed with valid JSON: %v", err)
	}
	if conf == nil {
		t.Error("NewConfiguration returned nil with valid JSON")
	}
	if !conf.Debug {
		t.Error("Debug should be true")
	}
	if conf.Mqtt.Server != "tcp://localhost:1883" {
		t.Errorf("Expected server 'tcp://localhost:1883', got '%s'", conf.Mqtt.Server)
	}
}

func TestNewConfiguration_InvalidJSON(t *testing.T) {
	// Создаем временный файл с невалидным JSON
	tmpFile, err := os.CreateTemp("", "test-config-*.json")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpFile.Name())

	// Пишем невалидный JSON
	if err := os.WriteFile(tmpFile.Name(), []byte("{invalid json}"), 0644); err != nil {
		t.Fatal(err)
	}

	// Тестируем загрузку
	conf, err := NewConfiguration(tmpFile.Name())
	if err == nil {
		t.Error("NewConfiguration should fail with invalid JSON")
	}
	if conf != nil {
		t.Error("NewConfiguration should return nil with invalid JSON")
	}
}

func TestNewConfiguration_FileNotFound(t *testing.T) {
	conf, err := NewConfiguration("/non/existent/file.json")
	if err == nil {
		t.Error("NewConfiguration should fail with non-existent file")
	}
	if conf != nil {
		t.Error("NewConfiguration should return nil with non-existent file")
	}
}

func TestConfigurationValidation(t *testing.T) {
	tests := []struct {
		name    string
		config  string
		wantErr bool
	}{
		{
			name: "valid minimal config",
			config: `{
				"debug": false,
				"mqtt": {
					"server": "tcp://localhost:1883",
					"base_topic": "test",
					"client_id": "test-client"
				},
				"devices": []
			}`,
			wantErr: false,
		},
		{
			name: "empty mqtt object",
			config: `{
				"debug": false,
				"mqtt": {},
				"devices": []
			}`,
			wantErr: false, // JSON парсится, валидация будет позже
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmpFile, err := os.CreateTemp("", "test-*.json")
			if err != nil {
				t.Fatal(err)
			}
			defer os.Remove(tmpFile.Name())

			if err := os.WriteFile(tmpFile.Name(), []byte(tt.config), 0644); err != nil {
				t.Fatal(err)
			}

			conf, err := NewConfiguration(tmpFile.Name())
			if tt.wantErr {
				if err == nil {
					t.Error("Expected error but got none")
				}
			} else {
				if err != nil {
					t.Errorf("Did not expect error but got: %v", err)
				}
				if conf == nil {
					t.Error("Expected configuration but got nil")
				}
			}
		})
	}
}

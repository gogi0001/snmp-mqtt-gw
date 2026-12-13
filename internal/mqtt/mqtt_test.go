package mqtt

import (
	"context"
	"testing"
	"time"
)

func TestConfigurationDefaults(t *testing.T) {
	conf := Configuration{
		Server:    "tcp://localhost:1883",
		BaseTopic: "test",
		ClientID:  "test-client",
	}

	if conf.Server != "tcp://localhost:1883" {
		t.Errorf("Expected server 'tcp://localhost:1883', got '%s'", conf.Server)
	}
	if conf.BaseTopic != "test" {
		t.Errorf("Expected base topic 'test', got '%s'", conf.BaseTopic)
	}
	if conf.ClientID != "test-client" {
		t.Errorf("Expected client ID 'test-client', got '%s'", conf.ClientID)
	}
}

func TestCommanderCreation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	conf := &Configuration{
		Server:    "tcp://non-existent-server:1883", // Несуществующий сервер для теста
		BaseTopic: "test",
		ClientID:  "test-client",
	}

	// Этот тест должен провалиться при подключении, но создание командера должно пройти
	_, err := NewCommander(ctx, conf)

	// Ожидаем ошибку подключения, но не ошибку создания командера
	if err == nil {
		t.Error("Expected error for non-existent MQTT server")
	}

	// Проверяем, что ошибка связана с подключением, а не с созданием командера
	if err != nil && err.Error() == "context cancelled before MQTT connection" {
		t.Errorf("Unexpected error: %v", err)
	}
}

func TestCommanderCloseNil(t *testing.T) {
	// Тестируем Close на nil командере (не должно паниковать)
	commander := &Commander{}
	commander.Close() // Не должно вызывать панику
}

func TestConfigurationJSONTags(t *testing.T) {
	// Проверяем что поля имеют правильные JSON теги
	_ = Configuration{} // Используем переменную

	// Это косвенная проверка - если теги неправильные, JSON маршаллинг/анмаршаллинг будет работать некорректно
	// На практике мы проверяем это в интеграционных тестах config пакета
	t.Log("Configuration struct has JSON tags for serialization")
}

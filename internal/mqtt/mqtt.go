// Package mqtt публикует сообщения из очереди в MQTT-брокер.
//
// Commander создаёт клиента paho с авто-реконнектом и хранит признак
// подключения; MessagesQueueHandler разбирает внутреннюю очередь и отправляет
// сообщения в топик "<base_topic>/<topic сообщения>" с QoS 0.
package mqtt

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
)

// Configuration — секция "mqtt" конфигурационного файла.
//
// Поля Ca, Key, Cert, KeepAlive и Version разбираются, но пока не применяются
// к клиенту: TLS к брокеру не настраивается, keepalive остаётся дефолтным.
type Configuration struct {
	Server    string `json:"server"`     // адрес брокера, например tcp://localhost:1883
	User      string `json:"user"`       // логин, если требуется
	Password  string `json:"password"`   // пароль, в логи не попадает
	BaseTopic string `json:"base_topic"` // префикс всех топиков
	ClientID  string `json:"client_id"`  // MQTT client id
	Ca        string `json:"ca"`
	Key       string `json:"key"`
	Cert      string `json:"cert"`
	KeepAlive int    `json:"keep_alive"`
	Version   int    `json:"version"`
}

// Commander — подключение к брокеру и состояние готовности.
//
// Ready читается горутиной обработчика очереди и пишется колбэками paho
// (в том числе при авто-реконнекте), поэтому хранится в atomic, а не в bool.
type Commander struct {
	MqttClient mqtt.Client // клиент paho
	BaseTopic  string      // префикс топиков из конфига
	// ready читается из горутины обработчика очереди и пишется из колбэков
	// paho (реконнект), поэтому только атомик, а не bool.
	ready atomic.Bool
}

// IsReady сообщает, есть ли активное соединение с брокером.
func (_comm *Commander) IsReady() bool {
	return _comm.ready.Load()
}

// NewCommander подключается к брокеру и возвращает готовый Commander.
// Ошибку возвращает, если ctx уже отменён или брокер недоступен; после
// успешного подключения переподключением занимается paho (AutoReconnect).
//
// Командер создаётся до client.Connect(): колбэк OnConnect вызывается прямо
// из Connect() и должен менять уже существующий объект, а не nil.
func NewCommander(ctx context.Context, _conf *Configuration) (_commander *Commander, err error) {
	// Проверяем, не отменен ли контекст перед началом создания соединения
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("context cancelled before MQTT connection")
	default:
	}

	var messagePubHandler mqtt.MessageHandler = func(client mqtt.Client, msg mqtt.Message) {
		// Payload может быть большим и содержит телеметрию — только в debug.
		slog.Debug("mqtt message received",
			"topic", msg.Topic(),
			"payload_bytes", len(msg.Payload()),
		)
	}

	// Командер создаём до client.Connect(): OnConnect вызывается прямо из Connect(),
	// и раньше установка Ready была закомментирована, потому что _commander == nil.
	// Из-за этого после разрыва и авто-реконнекта шлюз молчал до перезапуска.
	commander := &Commander{BaseTopic: _conf.BaseTopic}

	opts := mqtt.NewClientOptions()
	opts.OnConnect = func(client mqtt.Client) {
		commander.ready.Store(true)
		slog.Info("mqtt connected", "broker", _conf.Server)
	}
	opts.OnConnectionLost = func(client mqtt.Client, err error) {
		commander.ready.Store(false)
		slog.Warn("mqtt connection lost", "broker", _conf.Server, "err", err)
	}
	opts.AutoReconnect = true
	opts.SetDefaultPublishHandler(messagePubHandler)

	opts.AddBroker(_conf.Server)

	if _conf.User != "" {
		slog.Debug("mqtt user", "user", _conf.User)
		opts.SetUsername(_conf.User)
	}
	if _conf.Password != "" {
		// Пароль в лог не пишем.
		opts.SetPassword(_conf.Password)
	}
	if _conf.ClientID != "" {
		slog.Debug("mqtt client id", "client_id", _conf.ClientID)
		opts.SetClientID(_conf.ClientID)
	}

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("can't connect to broker %s. Reason: %s", _conf.Server, token.Error())
	}

	commander.MqttClient = client
	commander.ready.Store(true)

	slog.Info("mqtt client ready", "broker", _conf.Server, "base_topic", _conf.BaseTopic)
	return commander, nil
}

// MessagesQueueHandler разбирает очередь и публикует сообщения в брокер.
// Работает до отмены ctx.
//
// Если соединения нет, сообщение отбрасывается с предупреждением: очередь
// не копит телеметрию на время простоя, иначе после реконнекта в брокер ушёл
// бы устаревший срез. Публикация идёт с QoS 0; отдельная горутина ждёт токен
// только ради записи в лог и не задерживает обработку следующих сообщений.
func (_comm *Commander) MessagesQueueHandler(ctx context.Context, msgQueue chan *message.Message) {
	for {
		select {
		case <-ctx.Done():
			slog.Info("mqtt queue handler stopped")
			return
		case m := <-msgQueue:
			if !_comm.ready.Load() {
				slog.Warn("message dropped: mqtt is not connected", "topic", m.Topic)
				continue
			}

			topic := _comm.BaseTopic + "/" + m.Topic
			token := _comm.MqttClient.Publish(topic, 0, false, m.Msg)
			go func() {
				select {
				case <-token.Done():
					if token.Error() != nil {
						slog.Error("mqtt publish failed", "topic", topic, "err", token.Error())
					} else {
						slog.Debug("mqtt published", "topic", topic, "payload_bytes", len(m.Msg))
					}
				case <-ctx.Done():
					// Контекст отменен, пропускаем ожидание подтверждения отправки
					slog.Debug("mqtt publish cancelled on shutdown", "topic", topic)
				}
			}()
		}
	}
}

// Close отключает MQTT клиент, если соединение было установлено.
// Безопасен для командера без клиента (например, при ошибке подключения).
func (_comm *Commander) Close() {
	if _comm.MqttClient != nil && _comm.MqttClient.IsConnected() {
		_comm.MqttClient.Disconnect(250) // 250ms wait for clean disconnect
		_comm.ready.Store(false)
		slog.Info("mqtt disconnected")
	}
}

package mqtt

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
)

type Configuration struct {
	Server    string `json:"server"`
	User      string `json:"user"`
	Password  string `json:"password"`
	BaseTopic string `json:"base_topic"`
	ClientID  string `json:"client_id"`
	Ca        string `json:"ca"`
	Key       string `json:"key"`
	Cert      string `json:"cert"`
	KeepAlive int    `json:"keep_alive"`
	Version   int    `json:"version"`
}

type Commander struct {
	MqttClient mqtt.Client
	BaseTopic  string
	// ready читается из горутины обработчика очереди и пишется из колбэков
	// paho (реконнект), поэтому только атомик, а не bool.
	ready atomic.Bool
}

// IsReady сообщает, есть ли активное соединение с брокером.
func (_comm *Commander) IsReady() bool {
	return _comm.ready.Load()
}

func NewCommander(ctx context.Context, _conf *Configuration) (_commander *Commander, err error) {
	// Проверяем, не отменен ли контекст перед началом создания соединения
	select {
	case <-ctx.Done():
		return nil, fmt.Errorf("context cancelled before MQTT connection")
	default:
	}

	var messagePubHandler mqtt.MessageHandler = func(client mqtt.Client, msg mqtt.Message) {
		fmt.Fprintf(os.Stdout, "received message: %s from topic: %s\n", msg.Payload(), msg.Topic())
	}

	// Командер создаём до client.Connect(): OnConnect вызывается прямо из Connect(),
	// и раньше установка Ready была закомментирована, потому что _commander == nil.
	// Из-за этого после разрыва и авто-реконнекта шлюз молчал до перезапуска.
	commander := &Commander{BaseTopic: _conf.BaseTopic}

	opts := mqtt.NewClientOptions()
	opts.OnConnect = func(client mqtt.Client) {
		commander.ready.Store(true)
		fmt.Fprintf(os.Stdout, "connected to broker\n")
	}
	opts.OnConnectionLost = func(client mqtt.Client, err error) {
		commander.ready.Store(false)
		fmt.Fprintf(os.Stderr, "lost connection to broker: %s\n", err)
	}
	opts.AutoReconnect = true
	opts.SetDefaultPublishHandler(messagePubHandler)

	opts.AddBroker(_conf.Server)

	if _conf.User != "" {
		fmt.Fprintf(os.Stdout, "\tuser:\t%s\n", _conf.User)
		opts.SetUsername(_conf.User)
	}
	if _conf.Password != "" {
		// Пароль в лог не пишем.
		opts.SetPassword(_conf.Password)
	}
	if _conf.ClientID != "" {
		fmt.Fprintf(os.Stdout, "\tclient_id:\t%s\n", _conf.ClientID)
		opts.SetClientID(_conf.ClientID)
	}

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return nil, fmt.Errorf("can't connect to broker %s. Reason: %s", _conf.Server, token.Error())
	}

	commander.MqttClient = client
	commander.ready.Store(true)

	fmt.Fprintf(os.Stdout, "mqtt client %s is ready\n", _conf.Server)
	return commander, nil
}

func (_comm *Commander) MessagesQueueHandler(ctx context.Context, msgQueue chan *message.Message) {
	for {
		select {
		case <-ctx.Done():
			fmt.Fprintf(os.Stdout, "MQTT message handler shutting down...\n")
			return
		case m := <-msgQueue:
			if !_comm.ready.Load() {
				fmt.Fprintf(os.Stderr, "MQTT not connected, dropping message for topic %s\n", m.Topic)
				continue
			}

			topic := _comm.BaseTopic + "/" + m.Topic
			token := _comm.MqttClient.Publish(topic, 0, false, m.Msg)
			go func() {
				select {
				case <-token.Done():
					if token.Error() != nil {
						fmt.Fprintf(os.Stderr, "Failed to send to %s: %s\n", topic, token.Error())
					} else {
						fmt.Fprintf(os.Stdout, "Sent to %s ok\n", topic)
					}
				case <-ctx.Done():
					// Контекст отменен, пропускаем ожидание подтверждения отправки
					fmt.Fprintf(os.Stdout, "Message send cancelled due to shutdown\n")
				}
			}()
		}
	}
}

// Close отключает MQTT клиент
func (_comm *Commander) Close() {
	if _comm.MqttClient != nil && _comm.MqttClient.IsConnected() {
		_comm.MqttClient.Disconnect(250) // 250ms wait for clean disconnect
		_comm.ready.Store(false)
		fmt.Fprintf(os.Stdout, "MQTT client disconnected\n")
	}
}

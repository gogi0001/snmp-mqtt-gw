package snmp

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
	"github.com/gosnmp/gosnmp"
)

func (_device *Device) GetChannelByOid(_oid string) (channel *Channel, err error) {
	for _, ch := range _device.Channels {
		if (_oid == ch.Oid) || (_oid == ("." + ch.Oid)) {
			channel = &ch
			return
		}
	}
	err = fmt.Errorf("can't find oid %s", _oid)
	return
}

func (_device *Device) Connect() (err error) {
	err = _device.Server.Connect()
	if err != nil {
		fmt.Fprintf(os.Stderr, "could not connect to %s (%s). err: %v\n", _device.Name, _device.Address, err)
		return
	}
	fmt.Fprintf(os.Stdout, "socket for %s (%s) ready to request\n", _device.Name, _device.Address)
	_device.Ready = true // Считаем сокет рабочим. Поскольку UDP, об ошибках узнаем только при запросе.
	// defer _device.Server.Conn.Close()
	return
}

func (_device *Device) Handler(ctx context.Context, msgQueue chan *message.Message) {
	for {
		// Проверка контекста в начале каждой итерации
		select {
		case <-ctx.Done():
			fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
			_device.Server.Conn.Close() // Закрываем SNMP соединение
			return
		default:
		}

		// Проверяем состояние соединения. Если не подключено, пробуем подключиться.
		if !_device.Ready {
			err := _device.Connect()
			if err != nil {
				fmt.Fprintf(os.Stdout, "next attempt to connect to %s after %d secs. err: %s\n", _device.Name, _device.SnmpTimeout, err)
				select {
				case <-time.After(time.Duration(_device.PollInterval) * time.Millisecond):
					continue
				case <-ctx.Done():
					fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
					_device.Server.Conn.Close() // Закрываем SNMP соединение
					return
				}
			}
		}

		// Теперь - полезная работа. Запрашиваем данные.

		var oids []string
		// var oidNames = make(map[string]string)
		for _, _channel := range _device.Channels {
			oids = append(oids, _channel.Oid)
			// oidNames["."+_channel.Oid] = _channel.Name
		}

		result, err2 := _device.Server.Get(oids) // Get() accepts up to g.MAX_OIDS

		if err2 != nil {
					// Отрабатываем ошибку запроса данных
					fmt.Fprintf(os.Stderr, "device %s Get() err: %v\n", _device.Name, err2)

					mqttMessage := message.Message{
						Msg:   "{ \"error\":\"" + string(err2.Error()) + "\"}",
						Topic: _device.Name + "/error",
					}
					fmt.Fprintf(os.Stdout, "device %s request failed\n", _device.Name)
					select {
					case msgQueue <- &mqttMessage:
						// Отправлено успешно, ждем перед следующей попыткой
					case <-ctx.Done():
						fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
						return
					}

					// Ожидание перед следующей попыткой с проверкой контекста
					select {
					case <-time.After(time.Duration(_device.PollInterval) * time.Millisecond):
						continue
					case <-ctx.Done():
						fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
						return
					}
				}

		var jsonChannels []string

		for _, variable := range result.Variables {
			channel, err := _device.GetChannelByOid(variable.Name)
			if err != nil {
				fmt.Fprintf(os.Stderr, "oid %s excluded. err %s\n", variable.Name, err)
				continue
			}
			// log.Sprintf("%s", channel.Name)
			channel.Variable = &variable

			// the Value of each variable returned by Get() implements
			// interface{}. You could do a type switch...
			switch variable.Type {
			case gosnmp.OctetString:
				// fmt.Fprintf(os.Stdout,"string: %s\n", string(variable.Value.([]byte)))
				var s string = fmt.Sprintf("\"%s\" : \"%s\"", channel.Name, string(variable.Value.([]byte)))
				jsonChannels = append(jsonChannels, s)
			default:
				// ... or often you're just interested in numeric values.
				// ToBigInt() will return the Value as a BigInt, for plugging
				// into your calculations.
				// fmt.Fprintf(os.Stdout,"number: %d\n", gosnmp.ToBigInt(variable.Value))
				var strChannel string
				value := gosnmp.ToBigInt(variable.Value)
				if channel.Scale != 0 {
					valFloat, _ := value.Float64()
					valFloat = valFloat * channel.Scale
					strChannel = fmt.Sprintf("\"%s\" : %.2f", channel.Name, valFloat)
				} else {
					strChannel = fmt.Sprintf("\"%s\" : %d", channel.Name, value)
				}

				jsonChannels = append(jsonChannels, strChannel)
			}
		}

		// Теперь пакуем к отправке пакет json
				var jsonPayload string = "{" + strings.Join(jsonChannels, ",") + "}"

				// fmt.Fprintf(os.Stdout,"sending payload: %s", jsonPayload)
				var topic string = _device.Name
				mqttMessage := message.Message{
					Msg:   jsonPayload,
					Topic: topic,
				}
				fmt.Fprintf(os.Stdout, "device %s request is done in %s\n", _device.Name, _device.latency)
				select {
				case msgQueue <- &mqttMessage:
					// Сообщение отправлено в очередь
				case <-ctx.Done():
					fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
					_device.Server.Conn.Close() // Закрываем SNMP соединение
					return
				}

				// Ожидание перед следующим запросом с проверкой контекста
				select {
				case <-time.After(time.Duration(_device.PollInterval) * time.Millisecond):
					// Продолжаем цикл
				case <-ctx.Done():
					fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
					_device.Server.Conn.Close() // Закрываем SNMP соединение
					return
				}
			}
}

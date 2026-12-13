package snmp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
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
	return
}

// closeConn закрывает SNMP-соединение, если оно было установлено.
// После неудачного Connect() Server.Conn остаётся nil, и безусловный Close()
// паниковал при остановке устройства, которое ни разу не подключилось.
func (_device *Device) closeConn() {
	if _device.Server != nil && _device.Server.Conn != nil {
		_ = _device.Server.Conn.Close()
	}
	_device.Ready = false
}

// errorPayload собирает JSON с текстом ошибки. Прежняя конкатенация строк
// давала невалидный JSON, если в тексте встречались кавычки или обратные слэши.
func errorPayload(err error) string {
	data, marshalErr := json.Marshal(map[string]string{"error": err.Error()})
	if marshalErr != nil {
		return `{"error":"unknown error"}`
	}
	return string(data)
}

// buildPayload собирает JSON-нагрузку из ответа SNMP: ключ — имя канала,
// значение — строка для OctetString либо число для остальных типов.
func (_device *Device) buildPayload(variables []gosnmp.SnmpPDU) ([]byte, error) {
	values := make(map[string]interface{}, len(variables))
	for _, variable := range variables {
		channel, err := _device.GetChannelByOid(variable.Name)
		if err != nil {
			fmt.Fprintf(os.Stderr, "oid %s excluded. err %s\n", variable.Name, err)
			continue
		}

		if variable.Type == gosnmp.OctetString {
			if raw, ok := variable.Value.([]byte); ok {
				values[channel.Name] = string(raw)
			} else {
				values[channel.Name] = fmt.Sprint(variable.Value)
			}
			continue
		}

		value := gosnmp.ToBigInt(variable.Value)
		if channel.Scale != 0 {
			valFloat, _ := value.Float64()
			values[channel.Name] = json.RawMessage(fmt.Sprintf("%.2f", valFloat*channel.Scale))
			continue
		}
		values[channel.Name] = json.Number(value.String())
	}

	return json.Marshal(values)
}

// send кладёт сообщение в очередь, прерываясь по отмене контекста.
func send(ctx context.Context, msgQueue chan *message.Message, topic, payload string) bool {
	select {
	case msgQueue <- &message.Message{Msg: payload, Topic: topic}:
		return true
	case <-ctx.Done():
		return false
	}
}

// sleep ждёт указанный интервал и возвращает false, если контекст отменён.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-time.After(d):
		return true
	case <-ctx.Done():
		return false
	}
}

func (_device *Device) Handler(ctx context.Context, msgQueue chan *message.Message) {
	pollInterval := time.Duration(_device.PollInterval) * time.Millisecond

	stop := func() {
		fmt.Fprintf(os.Stdout, "Handler %s shutting down...\n", _device.Name)
		_device.closeConn()
	}

	for {
		// Проверка контекста в начале каждой итерации
		select {
		case <-ctx.Done():
			stop()
			return
		default:
		}

		// Проверяем состояние соединения. Если не подключено, пробуем подключиться.
		if !_device.Ready {
			err := _device.Connect()
			if err != nil {
				fmt.Fprintf(os.Stdout, "next attempt to connect to %s after %d ms. err: %s\n", _device.Name, _device.PollInterval, err)
				if !sleep(ctx, pollInterval) {
					stop()
					return
				}
				continue
			}
		}

		// Теперь - полезная работа. Запрашиваем данные.
		oids := make([]string, 0, len(_device.Channels))
		for _, _channel := range _device.Channels {
			oids = append(oids, _channel.Oid)
		}

		result, err := _device.Server.Get(oids) // Get() accepts up to g.MAX_OIDS
		if err != nil {
			// Отрабатываем ошибку запроса данных
			fmt.Fprintf(os.Stderr, "device %s Get() err: %v\n", _device.Name, err)
			if !send(ctx, msgQueue, _device.Name+"/error", errorPayload(err)) {
				stop()
				return
			}
			fmt.Fprintf(os.Stdout, "device %s request failed\n", _device.Name)

			// Ожидание перед следующей попыткой с проверкой контекста
			if !sleep(ctx, pollInterval) {
				stop()
				return
			}
			continue
		}

		payload, err := _device.buildPayload(result.Variables)
		if err != nil {
			fmt.Fprintf(os.Stderr, "device %s payload err: %v\n", _device.Name, err)
			if !send(ctx, msgQueue, _device.Name+"/error", errorPayload(err)) {
				stop()
				return
			}
		} else if !send(ctx, msgQueue, _device.Name, string(payload)) {
			stop()
			return
		}

		fmt.Fprintf(os.Stdout, "device %s request is done in %s\n", _device.Name, _device.latency)

		// Ожидание перед следующим запросом с проверкой контекста
		if !sleep(ctx, pollInterval) {
			stop()
			return
		}
	}
}

package snmp

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/gogi0001/snmp-mqtt-gw/internal/message"
	"github.com/gosnmp/gosnmp"
)

// GetChannelByOid находит канал по OID. Принимает OID как с ведущей точкой
// (так их отдаёт gosnmp в PDU.Name), так и без неё (так они пишутся в конфиге).
// Возвращает копию канала: изменение полей результата не влияет на устройство.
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

// Connect открывает SNMP-сокет и помечает устройство готовым к опросу.
// Для UDP успешный Connect не означает, что агент отвечает, — это выяснится
// на первом Get(). Ошибка возвращается вызывающему, чтобы тот решил, когда
// повторять попытку.
func (_device *Device) Connect() (err error) {
	if err = _device.Server.Connect(); err != nil {
		return err
	}
	slog.Info("snmp connection established",
		"device", _device.Name,
		"address", _device.Address,
		"port", _device.Port,
	)
	_device.Ready = true // Считаем сокет рабочим. Поскольку UDP, об ошибках узнаем только при запросе.
	return nil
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
//
// Числа отдаются как json.Number, чтобы не терять точность больших счётчиков;
// при заданном scale значение умножается и печатается с двумя знаками после
// запятой. Переменные, которых нет среди каналов устройства, пропускаются.
func (_device *Device) buildPayload(variables []gosnmp.SnmpPDU) ([]byte, error) {
	values := make(map[string]interface{}, len(variables))
	for _, variable := range variables {
		channel, err := _device.GetChannelByOid(variable.Name)
		if err != nil {
			// Повторяется на каждом опросе, поэтому только debug.
			slog.Debug("oid excluded: not found in device channels",
				"device", _device.Name,
				"oid", variable.Name,
			)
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
// Возвращает false, если контекст отменён раньше, чем освободилось место,
// — в этом случае вызывающий должен завершить работу.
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

// Handler — основной цикл опроса устройства; работает до отмены ctx.
//
// Одна итерация:
//  1. если сокет закрыт — Connect(), при ошибке пауза PollInterval и повтор;
//  2. Get() по всем каналам одним запросом;
//  3. при ошибке Get — публикация {"error": "..."} в топик "<device>/error";
//  4. успешный ответ превращается в JSON (buildPayload) и уходит в очередь
//     в топик "<device>";
//  5. пауза PollInterval перед следующим опросом.
//
// Первая ошибка каждого вида пишется в лог как Warn, повторные — как Debug,
// чтобы недоступное устройство не заливало журнал на каждом опросе.
// При отмене ctx соединение закрывается и горутина завершается.
func (_device *Device) Handler(ctx context.Context, msgQueue chan *message.Message) {
	pollInterval := time.Duration(_device.PollInterval) * time.Millisecond

	stop := func() {
		slog.Debug("device handler stopped", "device", _device.Name)
		_device.closeConn()
	}

	// Повторяющиеся ошибки не заливают журнал: первая — Warn, дальнейшие
	// того же вида — Debug, пока не восстановимся.
	connectFailureLogged := false
	getFailureLogged := false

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
				if !connectFailureLogged {
					slog.Warn("snmp connect failed, retrying",
						"device", _device.Name,
						"address", _device.Address,
						"port", _device.Port,
						"retry_ms", pollInterval.Milliseconds(),
						"err", err,
					)
					connectFailureLogged = true
				} else {
					slog.Debug("snmp connect failed", "device", _device.Name, "err", err)
				}

				if !sleep(ctx, pollInterval) {
					stop()
					return
				}
				continue
			}
			connectFailureLogged = false
		}

		// Теперь - полезная работа. Запрашиваем данные.
		oids := make([]string, 0, len(_device.Channels))
		for _, _channel := range _device.Channels {
			oids = append(oids, _channel.Oid)
		}

		result, err := _device.Server.Get(oids) // Get() accepts up to g.MAX_OIDS
		if err != nil {
			// Отрабатываем ошибку запроса данных
			if !getFailureLogged {
				slog.Warn("snmp get failed",
					"device", _device.Name,
					"oid_count", len(oids),
					"err", err,
				)
				getFailureLogged = true
			} else {
				slog.Debug("snmp get failed", "device", _device.Name, "err", err)
			}

			if !send(ctx, msgQueue, _device.Name+"/error", errorPayload(err)) {
				stop()
				return
			}

			// Ожидание перед следующей попыткой с проверкой контекста
			if !sleep(ctx, pollInterval) {
				stop()
				return
			}
			continue
		}
		getFailureLogged = false

		payload, err := _device.buildPayload(result.Variables)
		if err != nil {
			slog.Error("device payload build failed", "device", _device.Name, "err", err)
			if !send(ctx, msgQueue, _device.Name+"/error", errorPayload(err)) {
				stop()
				return
			}
		} else if !send(ctx, msgQueue, _device.Name, string(payload)) {
			stop()
			return
		}

		slog.Debug("device polled",
			"device", _device.Name,
			"latency", _device.latency,
			"channels", len(result.Variables),
		)

		// Ожидание перед следующим запросом с проверкой контекста
		if !sleep(ctx, pollInterval) {
			stop()
			return
		}
	}
}

// Package message описывает единицу публикации, которую устройства передают
// в MQTT-очередь.
package message

// Message — одна будущая публикация MQTT.
//
// Topic — суффикс, который обработчик очереди добавляет к base_topic из
// конфига: "<device>" для телеметрии и "<device>/error" для ошибок опроса.
// Msg — уже сериализованный JSON, отправляется в брокер как есть.
type Message struct {
	Topic string
	Msg   string
}

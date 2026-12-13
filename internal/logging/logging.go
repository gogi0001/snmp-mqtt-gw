// Package logging настраивает slog так, чтобы journald получал по одной
// строке на запись: уровень, сообщение и key=value атрибуты, без цвета
// и без многострочных блоков. Вывод идёт в stderr — systemd забирает оба
// потока и сам добавляет unit, PID и метку времени.
package logging

import (
	"log/slog"
	"os"
)

// Setup включает логирование в stderr. Уровень Debug включается флагом
// -debug или полем "debug": true в конфиге; отдельной секции логов в JSON нет,
// чтобы не усложнять конфигурацию.
func Setup(debug bool) {
	level := slog.LevelInfo
	if debug {
		level = slog.LevelDebug
	}

	handler := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})
	slog.SetDefault(slog.New(handler))
}

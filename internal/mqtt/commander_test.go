package mqtt

import (
	"sync"
	"testing"
)

func TestCommanderNotReadyByDefault(t *testing.T) {
	commander := &Commander{}
	if commander.IsReady() {
		t.Fatal("new commander must not be ready")
	}
}

// Ready читается обработчиком очереди и пишется колбэками paho:
// тест гоняется под -race и падает на обычном bool.
func TestCommanderReadyIsConcurrencySafe(t *testing.T) {
	commander := &Commander{}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				commander.ready.Store(j%2 == 0)
				_ = commander.IsReady()
			}
		}()
	}
	wg.Wait()
}

func TestCommanderCloseWithoutClient(t *testing.T) {
	commander := &Commander{}
	commander.Close()
}

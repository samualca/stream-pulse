package main

import (
	"encoding/json"
	"testing"
)

func TestWindowUsesOnlyPreviousObservations(t *testing.T) {
	rows := make([]string, window)
	for i := range rows {
		b, err := json.Marshal(Event{RPS: 100, CPU: 40})
		if err != nil {
			t.Fatal(err)
		}
		rows[i] = string(b)
	}
	warm, err := analyze(rows)
	if err != nil || warm.Ready {
		t.Fatalf("warmup: %+v, %v", warm, err)
	}
	rows = append(rows, `{"rps":200,"cpu":90}`)
	a, err := analyze(rows)
	if err != nil || !a.Ready || !a.Anomaly || a.Forecast != 100 || a.Next != 102 || a.Z != nil {
		t.Fatalf("unexpected spike: %+v, %v", a, err)
	}
}
func TestThresholdIsStrict(t *testing.T) {
	var rows []string
	for i := 0; i < 25; i++ {
		rows = append(rows, `{"rps":9}`, `{"rps":11}`)
	}
	a, err := analyze(append(rows, `{"rps":12}`))
	if err != nil || a.Z == nil || *a.Z != 2 || a.Anomaly {
		t.Fatalf("at threshold: %+v, %v", a, err)
	}
}

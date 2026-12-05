package main

import (
	"encoding/json"
	"math"
	"time"
)

const window = 50

type Event struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}
type Analysis struct {
	Timestamp time.Time `json:"timestamp"`
	RPS       float64   `json:"rps"`
	Baseline  int       `json:"baseline_count"`
	Ready     bool      `json:"ready"`
	Forecast  float64   `json:"forecast_rps"`
	Next      float64   `json:"next_forecast_rps"`
	MeanCPU   float64   `json:"smoothed_cpu"`
	Sigma     float64   `json:"sigma"`
	Z         *float64  `json:"z_score"`
	Anomaly   bool      `json:"anomaly"`
}

// The last event is scored against earlier observations, then enters the next forecast.
func analyze(rows []string) (Analysis, error) {
	var events []Event
	for _, row := range rows {
		var e Event
		if err := json.Unmarshal([]byte(row), &e); err != nil {
			return Analysis{}, err
		}
		events = append(events, e)
	}
	if len(events) == 0 {
		return Analysis{}, errEmpty
	}
	current := events[len(events)-1]
	prior := events[:len(events)-1]
	a := Analysis{Timestamp: current.Timestamp, RPS: current.RPS, Baseline: len(prior), Ready: len(prior) == window}
	var m2 float64
	for i, p := range prior {
		d := p.RPS - a.Forecast
		a.Forecast += d / float64(i+1)
		m2 += d * (p.RPS - a.Forecast)
	}
	if a.Ready {
		a.Sigma = math.Sqrt(math.Max(0, m2/float64(len(prior))))
		deviation := current.RPS - a.Forecast
		if a.Sigma > 0 {
			z := deviation / a.Sigma
			a.Z = &z
			a.Anomaly = math.Abs(z) > 2
		} else {
			a.Anomaly = deviation != 0
		}
	}
	latest := events
	if len(latest) > window {
		latest = latest[1:]
	}
	for _, e := range latest {
		a.Next += e.RPS / float64(len(latest))
		a.MeanCPU += e.CPU / float64(len(latest))
	}
	return a, nil
}

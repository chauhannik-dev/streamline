package main

import (
	"encoding/json"
	"errors"
	"strings"
)

type Event struct {
	Topic   string          `json:"topic"`
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func (e *Event) validate() error {
	if len(strings.TrimSpace(e.Topic)) == 0 || len(strings.TrimSpace(e.Type)) == 0 {
		return errors.New("topic and type are required")
	}
	if strings.ContainsAny(e.Type, "\r\n") {
		return errors.New("type must fit on one line")
	}
	return nil
}

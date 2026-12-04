package agent

import (
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// ModelExchange is the complete innermost model request and its complete
// response, recorded when Config.RequestLog is true.
type ModelExchange struct {
	Request  model.Request   `json:"request"`
	Response *schema.Message `json:"response,omitempty"`
}

var modelExchangeEntry = log.Register[ModelExchange]("agent.model_exchange", func(ModelExchange) error { return nil })

package websocket

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"

	"github.com/gorilla/websocket"
)

type BitMaxResponse struct {
	Subscription string
	Values       interface{}
}
type BitMaxProducer struct {
	Subscription string
	Client       http.Client
	BaseURL      string
	conn         *websocket.Conn
}

type MessageWriter interface {
	WriteMessage(messageType int, data []byte) error
}

func (bm *BitMaxProducer) NewConn() error {
	if bm.Subscription == "" {
		return errors.New("Subscription cannot be empty")
	}

	if bm.BaseURL == "" {
		return errors.New("BaseURL cannot be empty")
	}

	u := url.URL{Scheme: "wss",
		Host:     bm.BaseURL,
		Path:     "/realtime",
		RawQuery: "subscribe=" + url.QueryEscape(bm.Subscription),
	}

	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		return err
	}
	bm.conn = conn
	return nil

}

func (bm *BitMaxProducer) Reader(ctx context.Context) (<-chan *BitMaxResponse, <-chan error) {
	stream := make(chan *BitMaxResponse)
	errStream := make(chan error, 1)
	go func() {
		defer close(errStream)
		defer close(stream)
		defer bm.conn.Close()
	}()
	for {
		select {
		case <-ctx.Done():
			errStream <- ctx.Err()
			return stream, errStream
		default:
			_, message, err := bm.conn.ReadMessage()
			if err != nil {
				errStream <- err
				return stream, errStream
			}
			var val map[string]interface{}
			if err := json.Unmarshal(message, &val); err != nil {
				errStream <- err
				continue
			}
			stream <- &BitMaxResponse{
				Subscription: bm.Subscription,
				Values:       val,
			}
			return stream, errStream

		}

	}
}

func (bm *BitMaxProducer) Writer(writer MessageWriter) error {
	ctx := context.Background()
	if bm.conn == nil {
		if err := bm.NewConn(); err != nil {
			return err
		}
	}
	stream, errStream := bm.Reader(ctx)
	if errStream != nil {
		return errors.New("BitMaxProducer could not connect")
	}
	for {
		select {
		case msg := <-stream:
			data, err := json.Marshal(msg)
			if err != nil {
				return err
			}
			if err := writer.WriteMessage(websocket.TextMessage, data); err != nil {
				return err
			}
		}
	}
}

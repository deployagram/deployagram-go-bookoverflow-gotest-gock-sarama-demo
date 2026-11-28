package bookoverflow

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/IBM/sarama"
	"github.com/deployagram/deployagram-go-bookoverflow-gotest-gock-sarama-demo/internal/registry"
)

//go:embed schema/dont_forget_message.avsc
var suggestionSchema string

const publishTimeout = 30 * time.Second

// MessageProducer sends Kafka messages. A sarama.SyncProducer satisfies it.
type MessageProducer interface {
	SendMessage(msg *sarama.ProducerMessage) (int32, int64, error)
	Close() error
}

// Config says where BookOverflow publishes and where it asks for books.
type Config struct {
	Brokers         []string
	Topic           string
	Registry        *registry.Client
	ClassicBooksURL string
	// WrapProducer, when set, wraps the producer. A test uses it to add Deployagram's producer.
	WrapProducer func(sarama.SyncProducer) MessageProducer
}

// App is BookOverflow: an HTTP handler that publishes each suggestion.
type App struct {
	cfg      Config
	producer MessageProducer
	schemaID int
}

// New connects the producer and registers the suggestion schema for the topic's value.
func New(cfg Config) (*App, error) {
	scfg := sarama.NewConfig()
	scfg.Producer.RequiredAcks = sarama.WaitForAll
	scfg.Producer.Return.Successes = true
	sync, err := sarama.NewSyncProducer(cfg.Brokers, scfg)
	if err != nil {
		return nil, err
	}
	var producer MessageProducer = sync
	if cfg.WrapProducer != nil {
		producer = cfg.WrapProducer(sync)
	}
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()
	id, err := cfg.Registry.Register(ctx, cfg.Topic+"-value", suggestionSchema)
	if err != nil {
		_ = producer.Close()
		return nil, fmt.Errorf("register schema: %w", err)
	}
	return &App{cfg: cfg, producer: producer, schemaID: id}, nil
}

// Close stops the producer.
func (a *App) Close() {
	_ = a.producer.Close()
}

// Handler serves GET /BookOverflow/suggestion?email=...
func (a *App) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/BookOverflow/suggestion", a.handleSuggestion)
	return mux
}

func (a *App) handleSuggestion(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"message": "Method not allowed"})
		return
	}
	email := r.URL.Query().Get("email")
	if email == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"message": "The email parameter is required"})
		return
	}
	book, err := fetchRandomBook(r.Context(), a.cfg.ClassicBooksURL)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"message": err.Error()})
		return
	}
	if err := a.publish(r.Context(), NewSuggestionMessage(email, book)); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"message": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, book)
}

// publish encodes the message with the registered schema and sends it.
func (a *App) publish(ctx context.Context, message SuggestionMessage) error {
	value, err := a.cfg.Registry.Encode(ctx, a.schemaID, message)
	if err != nil {
		return err
	}
	_, _, err = a.producer.SendMessage(&sarama.ProducerMessage{Topic: a.cfg.Topic, Value: sarama.ByteEncoder(value)})
	return err
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, _ := json.Marshal(body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

var _ io.Reader
